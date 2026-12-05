package session

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/controller/jobstop"
	"github.com/gemhr/TaskMesh/internal/controller/outbox"
	"github.com/gemhr/TaskMesh/internal/controller/scheduler"
	"github.com/gemhr/TaskMesh/internal/platform/mysql"
	"google.golang.org/grpc/codes"
)

func wp3RegistrationPeak(t *testing.T, ctx context.Context, clients []pb.ExecutorControlClient, dir string, start time.Time) {
	timer := time.NewTimer(max(0, time.Until(start.Add(8*time.Second))))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return
	case <-timer.C:
	}
	var stats fleetSamples
	begin := time.Now()
	sequenceFan(t, 144, 24, func(i int) {
		r := request(fmt.Sprintf("wp3-peak-%04d", i), 1)
		c := clients[i%len(clients)]
		must(t, mixedTry(ctx, &stats, func(call context.Context) error {
			_, err := c.RegisterExecutor(call, r)
			return err
		}))
	})
	evidence(t, dir, "peak-registration", map[string]any{"offset_s": begin.Sub(start).Seconds(), "elapsed_s": time.Since(begin).Seconds(),
		"executors": 144, "fan": 24, "aligned_renewals": 240, "register": stats.record()})
}

func TestStage10HistoryPressure(t *testing.T) {
	ctx, db, dir := real(t)
	cfg, err := mysql.FromEnv()
	must(t, err)
	cfg.MaxOpen, cfg.MaxIdle = LeasePoolOpen, LeasePoolIdle
	leaseDB, err := mysql.Open(ctx, cfg)
	must(t, err)
	defer leaseDB.Close()
	svc := NewWithLeasePool(db, leaseDB)
	a := client(t, serveFixture(t, ctx, svc))
	b := client(t, serveFixture(t, ctx, NewWithLeasePool(db, leaseDB)))
	r := request("wp3-history", 1)
	ss, err := a.RegisterExecutor(ctx, r)
	must(t, err)
	id := authIdentity(r, ss)
	beats, stopBeats := context.WithCancel(ctx)
	defer stopBeats()
	keepWP3Lease(t, beats, a, r, ss)
	var jobs []int64
	before := mysqlCounters(t, ctx, db)

	load := func(name string, path pb.ExecutorControlClient, request *pb.ExecutionControlRequest, wantNext bool) {
		t.Helper()
		var res fleetSamples
		for range 120 {
			at := time.Now()
			page, err := path.GetExecutionControl(ctx, request)
			res.save(err, at, false)
			must(t, err)
			if (page.NextAfterAttemptId != 0) != wantNext || len(page.Intents)+len(page.PriorityIntents) != 0 {
				t.Fatal(page)
			}
		}
		evidence(t, dir, name, res.record())
	}
	req := &pb.ExecutionControlRequest{Session: id, Limit: 100, BoundedScan: true}
	first := planCommands(t, ctx, db, r.ExecutorId, "wp3-short", 12)
	jobs = append(jobs, first)
	load("history-short", a, req, false)
	jobs = append(jobs, planCommands(t, ctx, db, r.ExecutorId, "wp3-near", 86))
	load("history-near", a, req, false)
	jobs = append(jobs, planCommands(t, ctx, db, r.ExecutorId, "wp3-long", 30))
	jobs = append(jobs, planCommands(t, ctx, db, r.ExecutorId, "wp3-more", 52))
	load("history-long", a, req, true)
	claims, _, err := outbox.New(db).ClaimBatch(ctx, "wp3-history", 1, time.Minute)
	must(t, err)
	if len(claims) != 1 || claims[0].ManifestID != first {
		t.Fatal(claims)
	}
	report, err := prepareReport(ctx, a, id, claims[0], 1)
	must(t, err)
	old := report.Report.AttemptId
	fact := jobstop.New(db)
	start := time.Now()
	for i, job := range jobs {
		_, err := fact.Cancel(ctx, job, fmt.Sprintf("wp3-dense-%d", i), "高密度停止专项")
		must(t, err)
	}
	var priority int64
	must(t, db.QueryRowContext(ctx, "SELECT MAX(id) FROM execution_attempts WHERE executor_id=?", r.ExecutorId).Scan(&priority))
	req.PriorityAttemptIds = []int64{priority}
	page, err := a.GetExecutionControl(ctx, req)
	must(t, err)
	firstDiscovery := time.Since(start)
	if page.ThroughAttemptId != priority || page.NextAfterAttemptId == 0 ||
		len(page.PriorityIntents) != 1 || page.PriorityIntents[0].AttemptId != priority {
		t.Fatal(page)
	}
	if os.Getenv("TASKMESH_STAGE11_HISTORY_PROBE") == "1" {
		var oldWindow, oldProjection, optimized, jsonPlan string
		must(t, db.QueryRowContext(ctx, `EXPLAIN ANALYZE SELECT id FROM execution_attempts
 WHERE executor_id=? AND id>? AND id<=? ORDER BY id LIMIT ?`, r.ExecutorId, 0, priority, 101).Scan(&oldWindow))
		must(t, db.QueryRowContext(ctx, `EXPLAIN ANALYZE WITH targets AS (
 SELECT id,execution_unit_id,executor_id,executor_session_epoch FROM execution_attempts
 WHERE executor_id=? AND id>? AND id<=? ORDER BY id LIMIT ?)`+controlIntentProjection, r.ExecutorId, 0, page.NextAfterAttemptId, 100).Scan(&oldProjection))
		must(t, db.QueryRowContext(ctx, "EXPLAIN ANALYZE "+boundedControlPageSQL, r.ExecutorId, 0, priority, 101).Scan(&optimized))
		must(t, db.QueryRowContext(ctx, "EXPLAIN FORMAT=JSON "+boundedControlPageSQL, r.ExecutorId, 0, priority, 101).Scan(&jsonPlan))
		evidence(t, dir, "history-control-plans", map[string]any{
			"original_window": oldWindow, "original_projection": oldProjection, "combined": optimized, "combined_json": json.RawMessage(jsonPlan),
		})
	}

	seen := map[int64]bool{}
	for _, v := range page.Intents {
		seen[v.AttemptId] = true
	}
	high := page.ThroughAttemptId
	added := planCommands(t, ctx, db, r.ExecutorId, "wp3-after-high-water", 1)
	_, err = fact.Cancel(ctx, added, "wp3-after-high-water", "固定高水位后提交")
	must(t, err)
	after := page.NextAfterAttemptId
	pages := 1
	for after != 0 {
		pages++
		p, err := b.GetExecutionControl(ctx, &pb.ExecutionControlRequest{Session: id, BoundedScan: true, Limit: 100, ThroughAttemptId: high, AfterAttemptId: after})
		must(t, err)
		for _, v := range p.Intents {
			if seen[v.AttemptId] || v.AttemptId > high {
				t.Fatal(v)
			}
			seen[v.AttemptId] = true
		}
		after = p.NextAfterAttemptId
	}
	if len(seen) != 180 || !seen[old] || !seen[priority] {
		t.Fatal(len(seen), old, priority)
	}
	var addedAttempt int64
	must(t, db.QueryRowContext(ctx, "SELECT a.id FROM execution_attempts a JOIN execution_units u ON u.id=a.execution_unit_id WHERE u.job_id=?", added).Scan(&addedAttempt))
	stopBeats()
	// 历史 Grant 与原 Attempt 对账；换代只允许历史观察，不授权旧执行。
	_, err = db.ExecContext(ctx, "UPDATE executor_nodes SET lease_until=UTC_TIMESTAMP(6)-INTERVAL 1 SECOND WHERE id=?", r.ExecutorId)
	must(t, err)
	successor := request(r.ExecutorId, 2)
	next, err := b.RegisterExecutor(ctx, successor)
	must(t, err)
	_, err = a.GetExecutionControl(ctx, req)
	expectControl(t, err, codes.FailedPrecondition)
	req.Session = authIdentity(successor, next)
	req.PriorityAttemptIds = []int64{old, addedAttempt}
	replay, err := b.GetExecutionControl(ctx, req)
	must(t, err)
	if next.SessionEpoch != ss.SessionEpoch+1 || len(replay.PriorityIntents) != 2 ||
		replay.PriorityIntents[0].AttemptId != old || replay.PriorityIntents[0].HistoricalLaunchId != report.Report.LaunchId ||
		replay.PriorityIntents[1].AttemptId <= high {
		t.Fatal(replay)
	}
	final := mysqlCounters(t, ctx, db)
	for k := range final {
		final[k] -= before[k]
	}
	evidence(t, dir, "history-dense", map[string]any{"short_attempts": 12, "near_attempts": 98, "historical_attempts": len(seen),
		"stops": len(jobs) + 1, "pages": pages, "fixed_high_water": high, "controller_switch": true, "old_grant_observed": old,
		"first_discovery_ms": firstDiscovery.Milliseconds(), "all_pages_ms": time.Since(start).Milliseconds(), "mysql_delta": final})
	wp3DenseMix(t, ctx, db, svc, b, req, dir)
}

func wp3DenseMix(t *testing.T, ctx context.Context, db *sql.DB, svc *Service, c pb.ExecutorControlClient, history *pb.ExecutionControlRequest, dir string) {
	node := request("wp3-history-resource", 1)
	session, err := c.RegisterExecutor(ctx, node)
	must(t, err)
	id := authIdentity(node, session)
	job, _ := controlledPlan(t, ctx, db, "history-pressure-resource", 1, 1)
	env := envID(t, ctx, db, job)
	catalog := scheduler.New(db)
	resource, err := catalog.RegisterResource(ctx, "history-pressure-resource", controlledResource, "history-pressure-resource", node.ExecutorId)
	must(t, err)
	must(t, catalog.SetHealth(ctx, resource, "HEALTHY"))
	report, key := boundResource(t, ctx, db, c, id, job, env, resource, 99)
	_, err = c.AccessResource(ctx, key)
	must(t, err)
	key.Renew = true
	var beforeHeart, beforeRenew, beats, renew, pages fleetSamples
	probe := func(heartStats, renewStats *fleetSamples) {
		for range 8 {
			must(t, mixedTry(ctx, heartStats, func(call context.Context) error {
				_, err := c.Heartbeat(call, heart(node, session))
				return err
			}))
			must(t, mixedTry(ctx, renewStats, func(call context.Context) error {
				_, err := c.AccessResource(call, key)
				return err
			}))
		}
	}
	probe(&beforeHeart, &beforeRenew)
	poolBefore := db.Stats()
	before := mysqlCounters(t, ctx, db)
	load, stop := context.WithCancel(ctx)
	var pullers sync.WaitGroup
	for range 7 {
		pullers.Go(func() {
			for load.Err() == nil {
				at := time.Now()
				p, err := c.GetExecutionControl(load, history)
				if load.Err() == nil {
					pages.save(err, at, false)
					if err == nil && (p.GetNextAfterAttemptId() == 0 || len(p.GetPriorityIntents()) != 2) {
						t.Error("高密度投影缺少分页或优先事实")
					}
				}
			}
		})
	}
	probe(&beats, &renew)
	stop()
	pullers.Wait()
	after := mysqlCounters(t, ctx, db)
	for k := range after {
		after[k] -= before[k]
	}
	finishPool := db.Stats()
	_, err = c.ReportExecution(ctx, report)
	must(t, err)
	_, err = c.ReportStopEvidence(ctx, safetyRequest(t, id, safetyFact(report.Report)))
	must(t, err)
	must(t, svc.settleControlledResource(ctx, job, env, resource))
	evidence(t, dir, "history-dense-mix", map[string]any{"history_pages": pages.record(), "heartbeat_baseline": beforeHeart.record(),
		"renewal_baseline": beforeRenew.record(), "heartbeat_under_load": beats.record(), "renewal_under_load": renew.record(),
		"main_pool_waits": finishPool.WaitCount - poolBefore.WaitCount, "mysql_delta": after, "resource_settled": true})
}
