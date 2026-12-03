package session

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"fmt"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/controller/jobstop"
	"github.com/gemhr/TaskMesh/internal/controller/outbox"
	"github.com/gemhr/TaskMesh/internal/platform/journal"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestExecutorStopControlCapacity(t *testing.T) {
	ctx, db, dir := real(t)
	address := serveFixture(t, ctx, New(db))
	c := client(t, address)
	for _, n := range []int{1000, 10000} {
		id := fmt.Sprintf("wp2-control-%d", n)
		req := request(id, 1)
		session, err := c.RegisterExecutor(ctx, req)
		must(t, err)
		identity := authIdentity(req, session)
		beatCtx, stopBeat := context.WithCancel(ctx)
		beatDone := make(chan error, 1)
		go func() {
			tick := time.NewTicker(3 * time.Second)
			defer tick.Stop()
			for {
				select {
				case <-beatCtx.Done():
					beatDone <- nil
					return
				case <-tick.C:
					call, cancel := context.WithTimeout(beatCtx, time.Second)
					_, e := c.Heartbeat(call, heart(req, session))
					cancel()
					if e != nil && beatCtx.Err() == nil {
						beatDone <- e
						return
					}
				}
			}
		}()
		defer stopBeat()
		prep := time.Now()
		earlier := planCommands(t, ctx, db, id, id+"-earlier", 1)
		main := planCommands(t, ctx, db, id, id+"-bulk", n)
		priority := planCommands(t, ctx, db, id, id+"-priority", 1)
		attempt := func(job int64) int64 {
			var a int64
			must(t, db.QueryRowContext(ctx, "SELECT current_attempt_id FROM execution_units WHERE job_id=? AND plan_key=0", job).Scan(&a))
			return a
		}
		read := func(after, through int64, priorities ...int64) *pb.ExecutionControlReply {
			t.Helper()
			call, cancel := context.WithTimeout(ctx, time.Second)
			defer cancel()
			p, e := c.GetExecutionControl(call, &pb.ExecutionControlRequest{Session: identity, BoundedScan: true, Limit: 100, AfterAttemptId: after, ThroughAttemptId: through, PriorityAttemptIds: priorities})
			must(t, e)
			return p
		}
		first := read(0, 0)
		if first.NextAfterAttemptId < attempt(earlier) || first.ThroughAttemptId != attempt(priority) || len(first.Intents) != 0 {
			t.Fatal(first)
		}
		stops := jobstop.New(db)
		cancelJob := func(job int64) jobstop.Fact {
			f, e := stops.Cancel(ctx, job, "capacity-stop", "wp2 control fixture")
			must(t, e)
			return f
		}
		cancelJob(earlier)
		cancelJob(priority)
		late := planCommands(t, ctx, db, id, id+"-late", 1)
		cancelJob(late)
		q := read(first.NextAfterAttemptId, first.ThroughAttemptId, attempt(priority))
		if len(q.PriorityIntents) != 1 || q.PriorityIntents[0].JobId != priority || q.ThroughAttemptId >= attempt(late) {
			t.Fatal(q)
		}
		sparseStarted := time.Now()
		pages := 2
		sparse := map[int64]int{}
		for {
			for _, v := range q.Intents {
				sparse[v.JobId]++
			}
			if q.NextAfterAttemptId == 0 {
				break
			}
			q = read(q.NextAfterAttemptId, first.ThroughAttemptId)
			pages++
		}
		if len(sparse) != 1 || sparse[priority] != 1 {
			t.Fatal(sparse)
		}
		sparseMS := time.Since(sparseStarted).Milliseconds()
		restart := read(0, 0)
		if len(restart.Intents) != 1 || restart.Intents[0].JobId != earlier || restart.ThroughAttemptId != attempt(late) {
			t.Fatal(restart)
		}
		if end := read(attempt(priority), restart.ThroughAttemptId); len(end.Intents) != 1 || end.Intents[0].JobId != late {
			t.Fatal(end)
		}

		// 用批量夹具建立 grant，测量真实 gRPC、停止事务和 SQLite 证据持久化。
		// 真实 T7 和 OS 证据由 Linux 功能实验验证。
		_, err = db.ExecContext(ctx, "INSERT INTO execution_start_grants(attempt_id,request_id,launch_id,expires_at) SELECT a.id,LPAD(HEX(a.id),32,'0'),LOWER(LPAD(HEX(a.id),32,'0')),TIMESTAMPADD(HOUR,1,UTC_TIMESTAMP(6)) FROM execution_attempts a JOIN execution_units u ON u.id=a.execution_unit_id WHERE u.job_id=?", main)
		must(t, err)
		path := filepath.Join(dir, id+".sqlite")
		r, err := journal.OpenReceiver(ctx, journal.Config{Path: path, ExecutorID: id})
		must(t, err)
		defer r.Close()
		rows, err := db.QueryContext(ctx, "SELECT o.message_id,o.envelope FROM execution_units u JOIN outbox_events o ON o.attempt_id=u.current_attempt_id WHERE u.job_id=? ORDER BY u.plan_key", main)
		must(t, err)
		var inputs []journal.Input
		for rows.Next() {
			var input journal.Input
			must(t, rows.Scan(&input.MessageID, &input.Body))
			inputs = append(inputs, input)
		}
		must(t, rows.Err())
		must(t, rows.Close())
		if len(inputs) != n {
			t.Fatal(len(inputs))
		}
		for i := 0; i < n; i += journal.MaxBatch {
			got, _, e := r.ReceiveBatch(ctx, 1, inputs[i:min(n, i+journal.MaxBatch)])
			must(t, e)
			for _, x := range got {
				if x.Status != journal.Stored {
					t.Fatal(x)
				}
			}
		}
		prepMS := time.Since(prep).Milliseconds()
		f := cancelJob(main)
		commit, err := time.Parse(time.RFC3339Nano, f.AcceptedAt)
		must(t, err)
		apply := func(v *pb.ExecutionStopIntent) {
			must(t, r.ApplyStop(ctx, journal.StopIntent{
				JobID: v.JobId, UnitID: v.ExecutionUnitId, AttemptID: v.AttemptId, Epoch: v.OriginalEpoch,
				Version: v.StopVersion, Instance: v.OriginalInstanceId, Launch: v.HistoricalLaunchId, Request: v.StopRequestId,
				Source: v.Source, Reason: v.Reason, AcceptedAt: v.AcceptedAt,
			}, time.Now().UnixMicro()))
		}
		sweep := func(record bool) (int, []int64, time.Duration, time.Duration) {
			var after, through int64
			var delay []int64
			var rpcTime, sqliteTime time.Duration
			calls := 0
			for {
				start := time.Now()
				v := read(after, through)
				rpcTime += time.Since(start)
				calls++
				for _, item := range v.Intents {
					if item.JobId != main {
						continue
					}
					start = time.Now()
					apply(item)
					sqliteTime += time.Since(start)
					if record {
						delay = append(delay, time.Since(commit).Microseconds())
					}
				}
				after, through = v.NextAfterAttemptId, v.ThroughAttemptId
				if after == 0 {
					return calls, delay, rpcTime, sqliteTime
				}
			}
		}
		calls, lats, rpcTime, sqliteTime := sweep(true)
		if len(lats) != n {
			t.Fatal(len(lats), n)
		}
		replayCalls, _, _, replayTime := sweep(false)
		must(t, r.Close())
		r, err = journal.OpenReceiver(ctx, journal.Config{Path: path, ExecutorID: id})
		must(t, err)
		high, err := r.SafetyEvidenceBound(ctx)
		must(t, err)
		seen := 0
		for after := int64(0); after < high; {
			page, e := r.PendingSafetyEvidence(ctx, after, high, 128)
			must(t, e)
			if len(page) == 0 {
				break
			}
			for _, proof := range page {
				d := sha256.Sum256(proof.Body)
				if fmt.Sprintf("%x", d) != fmt.Sprintf("%x", proof.Digest) {
					t.Fatal(proof.Seq)
				}
			}
			seen += len(page)
			after = page[len(page)-1].Seq
		}
		must(t, r.Close())
		audit, err := sql.Open("sqlite", path)
		must(t, err)
		var targets, stopped, pending, reports int
		must(t, audit.QueryRow("SELECT (SELECT count(*) FROM journal_stop_targets),(SELECT count(*) FROM journal_receipts WHERE state='STOPPED_BEFORE_START'),(SELECT count(*) FROM journal_safety_evidence WHERE state='PENDING'),(SELECT count(*) FROM journal_reporting)").Scan(&targets, &stopped, &pending, &reports))
		must(t, audit.Close())
		if targets != n || stopped != n || pending != n || seen != n || reports != 0 {
			t.Fatal(targets, stopped, pending, seen, reports)
		}
		stopBeat()
		must(t, <-beatDone)
		slices.Sort(lats)
		evidence(t, dir, id, map[string]any{
			"preparation_ms": prepMS, "logical_node": id, "sparse_emitted": len(sparse), "sparse_pages": pages, "sparse_elapsed_ms": sparseMS,
			"before_cursor_seen_next_round": true, "new_attempt_deferred_then_seen": true, "priority_precedes_history": true,
			"unique_received": n, "durably_sealed": targets, "actually_stopped_by_os": 0, "pending_fixture_safety_evidence": pending,
			"verified_after_reopen": seen, "coverage": "fixture grants; no operating-system claims; formal gRPC and SQLite",
			"get_execution_control_rpcs": calls, "rpc_elapsed_ms": rpcTime.Milliseconds(), "sqlite_commits": n, "sqlite_ms": sqliteTime.Milliseconds(),
			"replay_rpcs": replayCalls, "replay_duplicate_targets": n, "replay_sqlite_ms": replayTime.Milliseconds(),
			"commit_to_seal_p50_p95_p99_us": []int64{lats[n*50/100-1], lats[n*95/100-1], lats[n*99/100-1]}, "max_us": lats[n-1],
		})
		t.Logf("targets=%d sparse_pages=%d dense_rpc=%d sqlite_ms=%d max_seal_us=%d pending=%d", n, pages, calls, sqliteTime.Milliseconds(), lats[n-1], pending)
	}
	testStopControlMixed(t, ctx, db, dir, address)
}

func testStopControlMixed(t *testing.T, ctx context.Context, db *sql.DB, dir, address string) {
	t.Helper()
	prepStarted := time.Now()
	const n = 3000
	var clients [8]pb.ExecutorControlClient
	for i := range clients {
		clients[i] = client(t, address)
	}
	req := make([]*pb.RegisterExecutorRequest, n)
	sessions := make([]*pb.ExecutorSession, n)
	for i := range n {
		req[i] = request("wp2-mix-"+strconv.Itoa(i), 1)
	}
	setup := controlLoadWith(t, ctx, db, n, 0, 8, time.Second, func(call context.Context, i, k int) error {
		s, e := clients[k].RegisterExecutor(call, req[i])
		if e == nil {
			sessions[i] = s
		}
		return e
	})
	if setup.Success != n {
		t.Fatal(setup)
	}
	workReq := request("wp2-mixed-work", 1)
	workerSession, err := clients[0].RegisterExecutor(ctx, workReq)
	must(t, err)
	workerID := authIdentity(workReq, workerSession)
	store := outbox.New(db)
	fenceJob := planCommands(t, ctx, db, workReq.ExecutorId, "wp2-mixed-stopped", 100)
	fenced, _, err := store.ClaimBatch(ctx, "wp2-mixed-stop", 100, time.Minute)
	must(t, err)
	if len(fenced) != 100 {
		t.Fatal(len(fenced))
	}
	requests := make([]*pb.AuthorizeStartRequest, len(fenced))
	for i, item := range fenced {
		if item.ManifestID != fenceJob {
			t.Fatal(item.ManifestID, fenceJob)
		}
		r := wireReceipt(workerID, item, int64(i+1))
		decision, e := clients[0].RecordReceipt(ctx, r)
		must(t, e)
		if decision.GetKind() != pb.ReceiptDecision_REGISTERED {
			t.Fatal(decision)
		}
		requests[i] = &pb.AuthorizeStartRequest{Receipt: r, RequestId: fmt.Sprintf("%032x", r.AttemptId)}
	}
	_, err = jobstop.New(db).Cancel(ctx, fenceJob, "wp2-mixed", "mixed authorization fence")
	must(t, err)
	normalJob := planCommands(t, ctx, db, workReq.ExecutorId, "wp2-mixed-live", 40)
	normal, _, err := store.ClaimBatch(ctx, "wp2-mixed-normal", 40, time.Minute)
	must(t, err)
	if len(normal) != 40 {
		t.Fatal(len(normal))
	}
	for _, item := range normal {
		if item.ManifestID != normalJob {
			t.Fatal(item.ManifestID, normalJob)
		}
	}
	prepMS := time.Since(prepStarted).Milliseconds()
	before := db.Stats()
	var heartbeats, controls, finished, blocked controlRound
	var wg sync.WaitGroup
	wg.Go(func() {
		heartbeats = controlLoadWith(t, ctx, db, n, 5*time.Second, 24, time.Second, func(call context.Context, i, k int) error {
			_, err := clients[k].Heartbeat(call, heart(req[i], sessions[i]))
			return err
		})
	})
	wg.Go(func() {
		controls = controlLoadWith(t, ctx, db, 600, 5*time.Second, 4, time.Second, func(call context.Context, i, k int) error {
			res, e := clients[k].GetExecutionControl(call, &pb.ExecutionControlRequest{Session: authIdentity(req[i], sessions[i]), BoundedScan: true})
			if e == nil && (len(res.Intents) != 0 || res.ThroughAttemptId != 0) {
				return status.Error(codes.DataLoss, "node without attempts returned control")
			}
			return e
		})
	})
	wg.Go(func() {
		finished = controlLoadWith(t, ctx, db, len(normal), 5*time.Second, 1, 2*time.Second, func(call context.Context, i, k int) error {
			r, e := prepareReport(call, clients[k], workerID, normal[i], int64(i+101))
			if e != nil {
				return e
			}
			_, e = clients[k].ReportExecution(call, r)
			return e
		})
	})
	wg.Go(func() {
		blocked = controlLoadWith(t, ctx, db, len(requests), 5*time.Second, 1, time.Second, func(call context.Context, i, k int) error {
			_, e := clients[k].AuthorizeStart(call, requests[i])
			if status.Code(e) == codes.FailedPrecondition && status.Convert(e).Message() == "job stopped" {
				return nil
			}
			if e == nil {
				return status.Error(codes.DataLoss, "new grant after stop")
			}
			return e
		})
	})
	wg.Wait()
	after := db.Stats()
	var live, epoch, badGrants, reports int
	must(t, db.QueryRowContext(ctx, "SELECT SUM(lease_until>UTC_TIMESTAMP(6)),SUM(session_epoch<>1) FROM executor_nodes WHERE id LIKE 'wp2-mix-%'").Scan(&live, &epoch))
	must(t, db.QueryRowContext(ctx, "SELECT count(*) FROM execution_start_grants g JOIN execution_units u ON u.current_attempt_id=g.attempt_id WHERE u.job_id=?", fenceJob).Scan(&badGrants))
	must(t, db.QueryRowContext(ctx, "SELECT count(*) FROM execution_reports r JOIN execution_units u ON u.current_attempt_id=r.attempt_id WHERE u.job_id=?", normalJob).Scan(&reports))
	evidence(t, dir, "wp2-control-mixed", map[string]any{
		"logical_nodes": n, "registration": setup, "heartbeat": heartbeats, "control_read": controls,
		"preparation_ms": prepMS, "normal_receipt_T7_T8": finished, "fenced_T7": blocked, "reports": reports, "illegal_grants": badGrants, "expires": n - live, "epoch_change": epoch,
		"pool_wait": after.WaitCount - before.WaitCount, "pool_wait_us": (after.WaitDuration - before.WaitDuration).Microseconds(),
	})
	if live != n || epoch != 0 || heartbeats.Success != n || finished.Success != 40 || blocked.Success != 100 || badGrants != 0 || reports != 40 {
		t.Fatal(live, epoch, heartbeats, controls)
	}
}
