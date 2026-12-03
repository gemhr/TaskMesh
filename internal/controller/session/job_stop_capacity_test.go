package session

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"sync"
	"testing"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/controller/generation"
	"github.com/gemhr/TaskMesh/internal/controller/jobstop"
	"github.com/gemhr/TaskMesh/internal/controller/outbox"
	"github.com/gemhr/TaskMesh/internal/platform/mysql"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type stopSQLSample struct {
	Transaction                        string
	RowsExamined, RowsAffected, LockUS int64
}

func stopSQLSampleAfter(t *testing.T, ctx context.Context, db *sql.DB) []stopSQLSample {
	t.Helper()
	rows, err := db.QueryContext(ctx, `SELECT SQL_TEXT,ROWS_EXAMINED,ROWS_AFFECTED,CAST(COALESCE(LOCK_TIME,0)/1000000 AS SIGNED)
 FROM performance_schema.events_statements_history_long
 WHERE THREAD_ID=(SELECT THREAD_ID FROM performance_schema.events_statements_history_long
 WHERE SQL_TEXT LIKE 'INSERT INTO job_stops(job_id,%' ORDER BY TIMER_END DESC LIMIT 1)
 AND (SQL_TEXT LIKE '%job_stops%' OR SQL_TEXT LIKE '%FROM manifests WHERE job_id=%' OR SQL_TEXT LIKE '%jobs WHERE id=%FOR UPDATE' OR SQL_TEXT LIKE 'UPDATE jobs SET status=%' OR SQL_TEXT IN ('START TRANSACTION','COMMIT','ROLLBACK','SET TRANSACTION ISOLATION LEVEL READ COMMITTED'))
 ORDER BY TIMER_END DESC LIMIT 8`)
	must(t, err)
	defer rows.Close()
	var sample []stopSQLSample
	for rows.Next() {
		var s stopSQLSample
		must(t, rows.Scan(&s.Transaction, &s.RowsExamined, &s.RowsAffected, &s.LockUS))
		sample = append(sample, s)
	}
	must(t, rows.Err())
	return sample
}

func TestJobStopCapacity(t *testing.T) {
	ctx, db, dir := real(t)
	g := generation.New(db)
	httpStop := newStopHTTP(t)
	httpStop.start(t, ctx, dir, "stop-capacity-api", true)
	fixture := client(t, serveFixture(t, ctx, New(db)))
	reg := request("stage8-capacity", 1)
	session, err := fixture.RegisterExecutor(ctx, reg)
	must(t, err)
	identity := authIdentity(reg, session)
	heartbeatCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		beat := time.NewTicker(3 * time.Second)
		defer beat.Stop()
		for {
			select {
			case <-heartbeatCtx.Done():
				done <- nil
				return
			case <-beat.C:
				call, stop := context.WithTimeout(heartbeatCtx, time.Second)
				_, e := fixture.Heartbeat(call, heart(reg, session))
				stop()
				if e != nil && heartbeatCtx.Err() == nil {
					done <- e
					return
				}
			}
		}
	}()
	type large struct {
		Units                                                                   int
		Job                                                                     int64
		PreparationMS, HTTPStopUS, AuditedUnits, AuditedAttempts, PendingOutbox int64
		SQL                                                                     []stopSQLSample
		BeforeAfter                                                             map[string]int64
	}
	var sizes []large
	for _, size := range []int{1000, 10000, 105000} {
		start := time.Now()
		job := planCommands(t, ctx, db, reg.ExecutorId, fmt.Sprintf("stage8-large-%d", size), size)
		s := large{Units: size, Job: job, PreparationMS: time.Since(start).Milliseconds(), BeforeAfter: map[string]int64{}}
		before := mysqlCounters(t, ctx, db)
		start = time.Now()
		f := httpStop.require(t, ctx, job, httpStop.write, "large", "capacity stop", 202)
		s.HTTPStopUS = time.Since(start).Microseconds()
		if f.State != "CANCELLING" || f.ScopeClosed {
			t.Fatal(f)
		}
		for k, v := range mysqlCounters(t, ctx, db) {
			s.BeforeAfter[k] = v - before[k]
		}
		s.SQL = stopSQLSampleAfter(t, ctx, db)
		if len(s.SQL) == 0 {
			t.Log("performance_schema 无语句明细，保留实际事务计数及索引证据")
		}
		must(t, db.QueryRowContext(ctx, `SELECT COUNT(*),COUNT(a.id),COALESCE(SUM(o.status='PENDING'),0) FROM execution_units u
 LEFT JOIN execution_attempts a ON a.id=u.current_attempt_id LEFT JOIN outbox_events o ON o.attempt_id=a.id WHERE u.job_id=?`, job).
			Scan(&s.AuditedUnits, &s.AuditedAttempts, &s.PendingOutbox))
		if s.AuditedUnits != int64(size) || s.AuditedAttempts != int64(size) || s.PendingOutbox != int64(size) {
			t.Fatal(s)
		}
		sizes = append(sizes, s)
		evidence(t, dir, "capacity-large-jobs", sizes)
	}
	// EXPLAIN 放在正式受理计时之外，只核对三个唯一键访问路径。
	plans := map[string]json.RawMessage{}
	for label, stmt := range map[string]string{
		"job_lock":  "SELECT status,stop_reason FROM jobs WHERE id=? FOR UPDATE",
		"manifest":  "SELECT EXISTS(SELECT 1 FROM manifests WHERE job_id=?)",
		"stop_fact": jobstop.SelectFact,
	} {
		var explain string
		must(t, db.QueryRowContext(ctx, "EXPLAIN FORMAT=JSON "+stmt, sizes[len(sizes)-1].Job).Scan(&explain))
		plans[label] = json.RawMessage(explain)
	}
	evidence(t, dir, "capacity-admission-explain", plans)
	actual := map[string]string{}
	for label, stmt := range map[string]string{
		"job_lock":     "SELECT status,stop_reason FROM jobs WHERE id=? FOR UPDATE",
		"manifest_key": "SELECT job_id FROM manifests WHERE job_id=?",
		"stop_fact":    jobstop.SelectFact,
	} {
		var explain string
		must(t, db.QueryRowContext(ctx, "EXPLAIN ANALYZE "+stmt, sizes[len(sizes)-1].Job).Scan(&explain))
		actual[label] = explain
	}
	evidence(t, dir, "capacity-admission-explain-actual", actual)
	if os.Getenv("TASKMESH_WP1_ADMISSION_ONLY") == "1" {
		cancel()
		must(t, <-done)
		return
	}
	plan := generation.Plan{ExecutorID: reg.ExecutorId, Items: []string{"request range"}}
	for _, n := range []int{1000, 10000} {
		scope := fmt.Sprintf("stop-cap-%d", n)
		start := time.Now()
		jobs := make([]int64, n)
		for i := range jobs {
			jobs[i], err = g.Accept(ctx, scope, fmt.Sprint(i), plan)
			must(t, err)
		}
		prep := time.Since(start).Milliseconds()
		facts := make([]jobstop.Fact, n)
		r := controlLoadWith(t, ctx, db, n, 0, 4, 3*time.Second, func(call context.Context, i, _ int) error {
			code, f, e := httpStop.post(call, http.DefaultClient, jobs[i], httpStop.write, "cap", "capacity stop")
			if e != nil {
				return status.Error(codes.Unavailable, e.Error())
			}
			if code != 202 {
				return status.Errorf(codes.Unknown, "unexpected HTTP %d", code)
			}
			facts[i] = f
			return nil
		})
		replays := controlLoadWith(t, ctx, db, n/10, 0, 4, 3*time.Second, func(call context.Context, i, _ int) error {
			code, f, e := httpStop.post(call, http.DefaultClient, jobs[i], httpStop.write, "cap", "capacity stop")
			if e != nil || code != 202 || f != facts[i] {
				return status.Error(codes.DataLoss, "wrong stop replay")
			}
			return nil
		})
		conflicts := controlLoadWith(t, ctx, db, n/100, 0, 4, 3*time.Second, func(call context.Context, i, _ int) error {
			code, _, e := httpStop.post(call, http.DefaultClient, jobs[i], httpStop.write, "cap", "conflicting-content")
			if e != nil || code != 409 {
				return status.Error(codes.DataLoss, "wrong conflict status")
			}
			return nil
		})
		rows, e := db.QueryContext(ctx, `SELECT j.id,s.request_id,s.version,s.source,s.reason,
 DATE_FORMAT(s.accepted_at,'%Y-%m-%dT%H:%i:%s.%fZ'),s.scope_closed,s.sweep_done,j.status FROM jobs j
 JOIN job_stops s ON s.job_id=j.id WHERE j.caller_scope=? ORDER BY j.id`, scope)
		must(t, e)
		count := 0
		for rows.Next() {
			var f jobstop.Fact
			var swept bool
			must(t, rows.Scan(&f.JobID, &f.RequestID, &f.Version, &f.Source, &f.Reason, &f.AcceptedAt, &f.ScopeClosed, &swept, &f.State))
			if count >= n || f != facts[count] || !swept || !f.ScopeClosed || f.State != "CANCELLING" {
				t.Fatal(f, count)
			}
			count++
		}
		must(t, rows.Err())
		must(t, rows.Close())
		evidence(t, dir, scope, map[string]any{"job_preparation_ms": prep, "jobs": n, "requests": n + n/10 + n/100, "unique": r, "replay": replays, "expected_conflicts": conflicts, "independent_reconciliation": count})
		if r.Success != n || replays.Success != n/10 || conflicts.Success != n/100 || count != n {
			t.Fatal(r, replays, conflicts, count)
		}
	}

	// 同版 Controller 服务与清扫装配在夹具进程，使用独立生产默认池，便于测量 database/sql 等待。
	controlCfg, e := mysql.FromEnv()
	must(t, e)
	controlDB, e := mysql.Open(ctx, controlCfg)
	must(t, e)
	t.Cleanup(func() { _ = controlDB.Close() })
	controlCtx, stopController := context.WithCancel(ctx)
	sweepDone := make(chan struct{})
	go func() {
		defer close(sweepDone)
		jobstop.New(controlDB).RunSweep(controlCtx, slog.New(slog.NewTextHandler(io.Discard, nil)))
	}()
	t.Cleanup(func() { stopController(); <-sweepDone })
	address := serveFixture(t, controlCtx, New(controlDB))
	clients := make([]pb.ExecutorControlClient, 8)
	for i := range clients {
		clients[i] = client(t, address)
	}
	store := outbox.New(db)
	fenceJob := planCommands(t, ctx, db, reg.ExecutorId, "stage8-capacity-fence", 1000)
	var fenced []outbox.Claim
	for range 2 {
		items, _, e := store.ClaimBatch(ctx, "stage8-fence", 500, time.Minute)
		must(t, e)
		fenced = append(fenced, items...)
	}
	if len(fenced) != 1000 {
		t.Fatal(len(fenced))
	}
	requests := make([]*pb.AuthorizeStartRequest, len(fenced))
	start := time.Now()
	prepared := controlLoadWith(t, ctx, db, len(fenced), 0, 4, 2*time.Second, func(call context.Context, i, c int) error {
		r := wireReceipt(identity, fenced[i], int64(i+1))
		d, e := clients[c].RecordReceipt(call, r)
		if e != nil {
			return e
		}
		if d.Kind != pb.ReceiptDecision_REGISTERED {
			return status.Error(codes.DataLoss, "not registered")
		}
		requests[i] = &pb.AuthorizeStartRequest{Receipt: r, RequestId: fmt.Sprintf("%032x", r.AttemptId)}
		return nil
	})
	if prepared.Success != len(fenced) {
		t.Fatal(prepared)
	}
	preparedMS := time.Since(start).Milliseconds()
	fenceStop := httpStop.require(t, ctx, fenceJob, httpStop.write, "fence", "fence capacity", 202)
	assertFence := func(call context.Context, i, c int) error {
		_, e := clients[c].AuthorizeStart(call, requests[i])
		if status.Code(e) == codes.FailedPrecondition && status.Convert(e).Message() == "job stopped" {
			return nil
		}
		if e == nil {
			return status.Error(codes.DataLoss, "unauthorized launch")
		}
		return e
	}
	beforeFence := controlDB.Stats()
	fencedRound := controlLoadWith(t, ctx, db, len(requests), 0, 4, 2*time.Second, assertFence)
	afterFence := controlDB.Stats()
	var grantCount, registeredCount int
	must(t, db.QueryRowContext(ctx, `SELECT COUNT(g.attempt_id),COUNT(r.attempt_id) FROM execution_units u
 JOIN execution_attempts a ON a.id=u.current_attempt_id LEFT JOIN execution_start_grants g ON g.attempt_id=a.id
 LEFT JOIN execution_receipts r ON r.attempt_id=a.id WHERE u.job_id=?`, fenceJob).Scan(&grantCount, &registeredCount))
	evidence(t, dir, "capacity-fence", map[string]any{"job_id": fenceJob, "stop": fenceStop, "receipt_preparation_ms": preparedMS, "receipt": prepared, "registered": registeredCount, "true_stop_rejection": fencedRound, "grants_and_launches": grantCount, "controller_pool_wait_count": afterFence.WaitCount - beforeFence.WaitCount, "controller_pool_wait_us": (afterFence.WaitDuration - beforeFence.WaitDuration).Microseconds()})
	if fencedRound.Success != len(requests) || grantCount != 0 || registeredCount != len(requests) {
		t.Fatal(fencedRound, grantCount, registeredCount)
	}

	const nodes = 3000
	start = time.Now()
	regs := make([]*pb.RegisterExecutorRequest, nodes)
	sessions := make([]*pb.ExecutorSession, nodes)
	for i := range regs {
		regs[i] = request(fmt.Sprintf("stage8-mix-%04d", i), 1)
	}
	enrolled := controlLoadWith(t, ctx, db, nodes, 0, 8, time.Second, func(call context.Context, i, c int) error {
		s, e := clients[c].RegisterExecutor(call, regs[i])
		if e == nil {
			sessions[i] = s
		}
		return e
	})
	if enrolled.Success != nodes {
		t.Fatal(enrolled)
	}
	healthy := planCommands(t, ctx, db, reg.ExecutorId, "stage8-mixed-healthy", 120)
	normal, _, err := store.ClaimBatch(ctx, "stage8-mixed", 120, time.Minute)
	must(t, err)
	if len(normal) != 120 {
		t.Fatal(len(normal))
	}
	for _, cl := range normal {
		if cl.ManifestID != healthy {
			t.Fatal(cl.ManifestID, healthy)
		}
	}
	t8 := make([]*pb.ReportExecutionRequest, 40)
	for i := range t8 {
		t8[i], err = prepareReport(ctx, clients[0], identity, normal[i], 2001+int64(i))
		must(t, err)
	}
	toStop := make([]int64, 60)
	for i := range toStop {
		toStop[i], err = g.Accept(ctx, "stage8-mix", fmt.Sprint(i), plan)
		must(t, err)
	}
	setupMS := time.Since(start).Milliseconds()
	// 四条共享业务槽供 T7/T8，停止 HTTP 使用独立 API 池，心跳使用总准入。
	startPool := controlDB.Stats()
	var rounds [5]controlRound
	var mix sync.WaitGroup
	mix.Go(func() {
		rounds[0] = controlLoadWith(t, ctx, db, nodes, 5*time.Second, 32, time.Second, func(call context.Context, i, c int) error {
			_, e := clients[c].Heartbeat(call, heart(regs[i], sessions[i]))
			return e
		})
	})
	mix.Go(func() {
		rounds[1] = controlLoadWith(t, ctx, db, len(normal)-len(t8), 5*time.Second, 2, 2*time.Second, func(call context.Context, i, c int) error {
			cl := normal[i+len(t8)]
			r := wireReceipt(identity, cl, 2101+int64(i))
			d, e := clients[c].RecordReceipt(call, r)
			if e != nil {
				return e
			}
			if d.Kind != pb.ReceiptDecision_REGISTERED {
				return status.Error(codes.DataLoss, "normal receipt rejected")
			}
			_, e = clients[c].AuthorizeStart(call, &pb.AuthorizeStartRequest{Receipt: r, RequestId: fmt.Sprintf("%032x", r.AttemptId)})
			return e
		})
	})
	mix.Go(func() { rounds[2] = controlLoadWith(t, ctx, db, 150, 5*time.Second, 1, 2*time.Second, assertFence) })
	mix.Go(func() {
		rounds[3] = controlLoadWith(t, ctx, db, len(t8), 5*time.Second, 1, 2*time.Second, func(call context.Context, i, c int) error {
			_, e := clients[c].ReportExecution(call, t8[i])
			return e
		})
	})
	mix.Go(func() {
		rounds[4] = controlLoadWith(t, ctx, db, len(toStop), 5*time.Second, 1, 3*time.Second, func(call context.Context, i, _ int) error {
			code, _, e := httpStop.post(call, http.DefaultClient, toStop[i], httpStop.write, "mixed", "mixed capacity")
			if e != nil || code != 202 {
				return status.Errorf(codes.Unavailable, "HTTP %d: %v", code, e)
			}
			return nil
		})
	})
	mix.Wait()
	endPool := controlDB.Stats()
	var live, epochs, stops, healthyGrants, reports, pending int
	must(t, db.QueryRowContext(ctx, `SELECT SUM(lease_until>UTC_TIMESTAMP(6)),SUM(session_epoch<>1) FROM executor_nodes WHERE id LIKE 'stage8-mix-%'`).Scan(&live, &epochs))
	must(t, db.QueryRowContext(ctx, `SELECT COUNT(*) FROM jobs j JOIN job_stops s ON j.id=s.job_id WHERE j.caller_scope='stage8-mix' AND s.scope_closed`).Scan(&stops))
	must(t, db.QueryRowContext(ctx, `SELECT COUNT(g.attempt_id),COUNT(r.attempt_id) FROM execution_units u
 JOIN execution_attempts a ON a.id=u.current_attempt_id LEFT JOIN execution_start_grants g ON a.id=g.attempt_id
 LEFT JOIN execution_reports r ON a.id=r.attempt_id WHERE u.job_id=?`, healthy).Scan(&healthyGrants, &reports))
	must(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM job_stops WHERE NOT sweep_done").Scan(&pending))
	evidence(t, dir, "capacity-mixed", map[string]any{
		"preparation_ms": setupMS, "logical_nodes": nodes, "enrollment": enrolled, "heartbeat": rounds[0], "healthy_receipt_and_T7": rounds[1],
		"stopped_T7": rounds[2], "T8": rounds[3], "HTTP_stop": rounds[4], "expired": nodes - live, "unexpected_epochs": epochs,
		"durable_mixed_stops": stops, "durable_healthy_grants": healthyGrants, "durable_T8": reports, "jobs_still_being_swept": pending,
		"fixture_mysql_pool": db.Stats(), "controller_pool": endPool, "controller_pool_wait_count": endPool.WaitCount - startPool.WaitCount, "controller_pool_wait_us": (endPool.WaitDuration - startPool.WaitDuration).Microseconds(),
	})
	if rounds[0].Success != nodes || rounds[1].Success != 80 || rounds[2].Success != 150 || rounds[3].Success != 40 || rounds[4].Success != 60 ||
		live != nodes || epochs != 0 || stops != 60 || healthyGrants != 120 || reports != 40 {
		t.Fatal(rounds, live, epochs, stops, healthyGrants, reports)
	}
	cancel()
	must(t, <-done)
}
