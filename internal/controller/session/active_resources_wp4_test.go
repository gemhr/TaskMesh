package session

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"os"
	"runtime"
	"sync"
	"testing"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/controller/aggregation"
	"github.com/gemhr/TaskMesh/internal/controller/history"
	"github.com/gemhr/TaskMesh/internal/controller/outbox"
	"github.com/gemhr/TaskMesh/internal/controller/scheduler"
	"github.com/gemhr/TaskMesh/internal/platform/mysql"
	"github.com/gemhr/TaskMesh/internal/platform/observability"
	"github.com/gemhr/TaskMesh/internal/platform/resourcelease"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
)

func TestActiveResourceRenewalWP4(t *testing.T) {
	_, db, dir := real(t)
	modeArchive := os.Getenv("TASKMESH_STAGE11_ARCHIVE_COMPETE")
	if modeArchive != "" {
		t.Run("completed_history_fixture", TestEnvironmentSequenceCapacity)
		if t.Failed() {
			t.FailNow()
		}
	}
	if modeArchive == "worker" {
		if os.Getenv("TASKMESH_STAGE10_DEPLOYMENT") != "1" || os.Getenv("TASKMESH_CASE_HISTORY_ARCHIVE") != "1" {
			t.Fatal("正式归档 Worker 专项需要独立 Controller 并启用归档")
		}
		// 此时隔离库只有刚建立的已结算历史夹具。构造超过保留期的测试时间，不修改容量任务的事实。
		_, err := db.Exec("UPDATE resource_safety_settlements SET settled_at=TIMESTAMPADD(DAY,-31,UTC_TIMESTAMP(6))")
		must(t, err)
	}
	soak := wp3SoakDuration(t)
	wp3 := os.Getenv("TASKMESH_STAGE10_WP3") == "1"
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Minute+soak)
	defer cancel()
	n := 3000
	if os.Getenv("TASKMESH_WP4_LIMITED_RESOURCES") == "1" {
		n = 1000
	}
	mode := os.Getenv("TASKMESH_STAGE10_WP2_MODE")
	final := mode == "Final" || mode == "Priority"
	leaseDB := db
	if final || mode == "Pool" {
		cfg, err := mysql.FromEnv()
		must(t, err)
		cfg.InterpolateParams = true // 与 WP1 固定容量对照使用同一客户端协议。
		cfg.MaxOpen, cfg.MaxIdle = LeasePoolOpen, LeasePoolIdle
		leaseDB, err = mysql.Open(ctx, cfg)
		must(t, err)
		defer leaseDB.Close()
	}
	svc := NewWithLeasePool(db, leaseDB)
	wp1 := os.Getenv("TASKMESH_STAGE11_WP1") == "1"
	if wp1 && os.Getenv("TASKMESH_STAGE10_DEPLOYMENT") != "1" {
		var stopMetrics func()
		ctx, stopMetrics = observability.Configure(ctx, slog.Default())
		defer stopMetrics()
		m := observability.From(ctx)
		cfg, err := mysql.FromEnv()
		must(t, err)
		defer m.TrackPool("controller_main", db)()
		defer m.TrackPool("controller_lease", leaseDB)()
		defer observability.ObserveMySQL(ctx, cfg, slog.Default())()
		svc.TrackAdmission(m)
	}
	endpoint := serveFixture(t, ctx, svc)
	var clients [16]pb.ExecutorControlClient
	for i := range clients {
		clients[i] = client(t, endpoint)
	}
	plan := makeSequencePlan(n, 1, "renewal")
	if soak > 0 || wp1 {
		// 承载长生命周期的 Job 使用单版本；并行的小 Job 单独覆盖三版本 HANDOFF。
		for i := range plan.Environments {
			plan.Environments[i].Versions = plan.Environments[i].Versions[:1]
		}
	}
	job := generateSequence(t, ctx, db, "wp4-active-renewal", plan)
	envs := make([]int64, n)
	rows, err := db.QueryContext(ctx, "SELECT id FROM environment_runs WHERE job_id=? ORDER BY environment_plan_key", job)
	must(t, err)
	for i := range envs {
		if !rows.Next() {
			t.Fatal("missing environment", i, rows.Err())
		}
		must(t, rows.Scan(&envs[i]))
	}
	must(t, rows.Close())

	regs := make([]*pb.RegisterExecutorRequest, n)
	sessions := make([]*pb.ExecutorSession, n)
	bindings := make([]scheduler.Binding, n)
	keys := make([]*pb.ResourceAccessRequest, n)
	issued := make([]time.Time, n)
	remaining := make([]int64, n)
	initialReports := make([]*pb.ReportExecutionRequest, n)
	nodes := make([]wp3Session, n)
	sch := scheduler.New(db)
	heartCtx, stopHearts := context.WithCancel(ctx)
	var heartbeats sync.WaitGroup
	defer func() { stopHearts(); heartbeats.Wait() }()
	var warmHeartStats, heartStats, controlStats, renewalStats, nextVersionStats fleetSamples
	measure := make(chan struct{})
	finishedMeasure := make(chan struct{})
	sequenceFan(t, n, 5, func(i int) {
		c := clients[i%len(clients)]
		reg := request(fmt.Sprintf("wp4-active-%04d", i), 1)
		sent := time.Now()
		session, err := c.RegisterExecutor(ctx, reg)
		must(t, err)
		regs[i], sessions[i] = reg, session
		if wp3 {
			nodes[i].start(heartCtx, reg, session, sent)
		}
		heartbeats.Go(func() {
			if wp3 {
				nodes[i].heartbeat(c, measure, finishedMeasure, &warmHeartStats, &heartStats)
				return
			}
			delay := 5 * time.Second
			retry := false
			for {
				select {
				case <-heartCtx.Done():
					return
				case <-time.After(jitterFleet(delay)):
				}
				at := time.Now()
				call, closeCall := context.WithTimeout(heartCtx, time.Second)
				_, err := c.Heartbeat(call, heart(reg, session))
				closeCall()
				select {
				case <-measure:
					if heartCtx.Err() == nil {
						heartStats.save(err, at, retry)
					}
				default:
					warmHeartStats.save(err, at, retry)
				}
				delay, retry = 5*time.Second, err != nil
				if retry {
					delay = time.Second
				}
			}
		})
		resource, err := sch.RegisterResource(ctx, reg.ExecutorId, controlledResource, "renewal", reg.ExecutorId)
		must(t, err)
		must(t, sch.SetHealth(ctx, resource, "HEALTHY"))
		bindings[i], err = sch.Allocate(ctx, scheduler.Candidate{Job: job, Environment: envs[i], Resource: resource, Executor: reg.ExecutorId, Epoch: session.SessionEpoch})
		must(t, err)
	})
	index := make(map[int64]int, n)
	for i, b := range bindings {
		index[b.Attempt] = i
	}
	store := outbox.NewResourceStore(db)
	var claims []outbox.Claim
	for len(claims) < n {
		batch, _, err := store.ClaimBatch(ctx, "wp4-resource", 64, 3*time.Minute)
		must(t, err)
		if len(batch) == 0 {
			t.Fatal("missing outbox", len(claims))
		}
		observations := make([]outbox.Observation, len(batch))
		for j, x := range batch {
			observations[j] = outbox.Observation{Ownership: x.Ownership, Outcome: outbox.ObservedRouted}
		}
		_, _, err = store.SettleBatch(ctx, observations)
		must(t, err)
		claims = append(claims, batch...)
	}
	var setup fleetSamples
	sequenceFan(t, n, 4, func(j int) {
		x := claims[j]
		i, ok := index[x.AttemptID]
		if !ok {
			t.Fatal(x.AttemptID)
		}
		c := clients[i%len(clients)]
		id := authIdentity(regs[i], sessions[i])
		must(t, mixedTry(ctx, &setup, func(call context.Context) error {
			r, err := prepareReport(call, c, id, x, int64(i+1))
			if err != nil {
				return err
			}
			k := &pb.ResourceAccessRequest{Session: id, JobId: job, ExecutionUnitId: r.Report.ExecutionUnitId, AttemptId: x.AttemptID,
				ResourceId: bindings[i].Resource, ResourceFencingToken: bindings[i].Token, LaunchId: r.Report.LaunchId}
			sentAt := time.Now()
			ack, err := c.AccessResource(call, k)
			if err == nil {
				keys[i], issued[i], remaining[i], initialReports[i] = k, sentAt, ack.GetLeaseRemainingMs(), r
			}
			return err
		}))
	})
	if os.Getenv("TASKMESH_STAGE10_DEPLOYMENT") == "1" {
		p := spawn(t, ctx, dir, "wp3-authority", "controller", "TASKMESH_METRICS_ADDR="+os.Getenv("TASKMESH_STAGE11_CONTROLLER_METRICS"))
		p.ready(t, ctx, `"msg":"service_started"`)
		for i := range clients {
			clients[i] = client(t, os.Getenv("TASKMESH_GRPC_ADDR"))
		}
		for i := range nodes {
			nodes[i].useClient(clients[i%len(clients)])
		}
	}
	profileBefore := stage10Snapshot(t, ctx, dir, "before", db)
	pool := db.Stats()
	leasePool := leaseDB.Stats()
	before := mysqlCounters(t, ctx, db)
	start := time.Now()
	var coldAtStart int
	if modeArchive == "worker" {
		must(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM archived_case_result_history").Scan(&coldAtStart))
	}
	close(measure)
	if modeArchive == "on" {
		cfg, err := mysql.FromEnv()
		must(t, err)
		cfg.MaxOpen, cfg.MaxIdle, cfg.InterpolateParams = 1, 1, true
		archiveDB, err := mysql.Open(ctx, cfg)
		must(t, err)
		t.Cleanup(func() { _ = archiveDB.Close() })
		archiveCtx, stopArchive := context.WithCancel(ctx)
		archiveDone := make(chan struct{})
		go func() {
			defer close(archiveDone)
			tick := time.NewTicker(100 * time.Millisecond)
			defer tick.Stop()
			a := history.NewArchiver(archiveDB)
			var total, failures int
			for {
				select {
				case <-archiveCtx.Done():
					evidence(t, dir, "archive-competition", map[string]int{"moved": total, "errors": failures})
					return
				case <-tick.C:
					call, cancel := context.WithTimeout(archiveCtx, 2*time.Second)
					batch, err := a.MoveBefore(call, start.UTC())
					cancel()
					if err != nil && archiveCtx.Err() == nil {
						failures++
					}
					if err == nil {
						total += batch.Moved
					}
				}
			}
		}()
		defer func() { stopArchive(); <-archiveDone }()
	}
	stopPoolSample := make(chan struct{})
	poolSamples := make(chan [][2]sql.DBStats, 1)
	go func() {
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		var samples [][2]sql.DBStats
		for {
			select {
			case <-tick.C:
				samples = append(samples, [2]sql.DBStats{db.Stats(), leaseDB.Stats()})
			case <-stopPoolSample:
				poolSamples <- samples
				return
			}
		}
	}()
	span := 65 * time.Second
	if soak > 0 {
		span = soak
	}
	endWindow := start.Add(span)
	var stopObserve func()
	if wp3 {
		stopObserve = wp3Observe(t, ctx, dir, db, leaseDB, nodes, &heartStats, &controlStats, &renewalStats, start)
		defer stopObserve()
	}
	noControl := os.Getenv("TASKMESH_STAGE10_NO_CONTROL") == "1"
	peak := os.Getenv("TASKMESH_STAGE10_PEAK") == "1"
	var workers sync.WaitGroup
	if os.Getenv("TASKMESH_STAGE10_PROFILE") == "1" {
		workers.Go(func() {
			time.Sleep(35 * time.Second)
			stage10Goroutines(t, dir)
		})
	}
	renewals := make([]int, n)
	renewalResults := make([]wp3Renewal, n)
	localStops := make([]error, n)
	controlChanges := make([]int, n)
	for i, key := range keys {
		c := clients[i%len(clients)]
		workers.Go(func() {
			if noControl {
				return
			}
			timer := time.NewTimer(time.Duration(i) * 2 * time.Second / time.Duration(n))
			defer timer.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-timer.C:
				}
				at := time.Now()
				if at.Sub(start) >= span {
					return
				}
				callCtx := ctx
				if wp3 {
					callCtx = nodes[i].ctx
				}
				call, closeCall := context.WithTimeout(callCtx, time.Second)
				req := &pb.ExecutionControlRequest{Session: key.Session, BoundedScan: true, Limit: 100}
				if mode == "Priority" {
					req.PriorityAttemptIds = []int64{key.AttemptId}
				}
				page, err := c.GetExecutionControl(call, req)
				closeCall()
				if err == nil && len(page.GetIntents())+len(page.GetPriorityIntents()) > 0 {
					controlChanges[i]++
				}
				controlStats.save(err, at, false)
				timer.Reset(jitterFleet(2 * time.Second))
			}
		})
		workers.Go(func() {
			renew := proto.CloneOf(key)
			renew.Renew = true
			delay := time.Duration(i) * 30 * time.Second / time.Duration(n)
			if peak && i < 240 {
				delay = max(0, time.Until(start.Add(8*time.Second)))
			}
			if final {
				parent := ctx
				if wp3 {
					parent = nodes[i].ctx
				}
				run, cancel := context.WithCancelCause(parent)
				defer cancel(nil)
				lease, err := resourcelease.New(run, cancel, issued[i], remaining[i])
				if err != nil {
					localStops[i] = err
					return
				}
				defer lease.Close()
				firstExpiry := issued[i].Add(time.Duration(remaining[i]) * time.Millisecond)
				for soak > 0 || renewals[i] < 2 {
					if soak > 0 && time.Now().Add(delay).After(endWindow) {
						renewalResults[i].NotDue++
						break
					}
					renewalResults[i].Due++
					err = lease.Renew(delay, func(call context.Context, retry bool) (int64, error) {
						at := time.Now()
						ack, err := c.AccessResource(call, renew)
						renewalStats.save(err, at, retry)
						return ack.GetLeaseRemainingMs(), err
					})
					if err != nil {
						cancel(err)
						localStops[i] = err
						renewalResults[i].Failure = err.Error()
						return
					}
					renewals[i]++
					renewalResults[i].Confirmed++
					renewalResults[i].LatestSafeMS = time.Until(lease.Deadline()).Milliseconds()
					if time.Now().After(endWindow) {
						renewalResults[i].Drained++
					}
					if time.Now().After(firstExpiry) {
						renewalResults[i].Crossed++
					}
					delay = lease.NormalDelay()
				}
				return
			}
			timer := time.NewTimer(delay)
			defer timer.Stop()
			for range 2 {
				select {
				case <-ctx.Done():
					return
				case <-timer.C:
				}
				if mixedTry(ctx, &renewalStats, func(call context.Context) error { _, err := c.AccessResource(call, renew); return err }) == nil {
					renewals[i]++
				}
				timer.Reset(jitterFleet(30 * time.Second))
			}
		})
	}
	if peak {
		workers.Go(func() { wp3RegistrationPeak(t, ctx, clients[:], dir, start) })
	}
	workers.Go(func() {
		timer := time.NewTimer(20 * time.Second)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		if os.Getenv("TASKMESH_STAGE10_DEPLOYMENT") == "1" {
			return // 部署对照采用独立进程后台流程，避免与显式夹具认领同一 Outbox。
		}
		// 在独立小 Job 上使用正式 T4 到 T10 和后继放行，不撤下已测的活跃资源。
		extra := request("wp4-active-extra", 1)
		c := clients[0]
		ss, err := c.RegisterExecutor(ctx, extra)
		must(t, err)
		extraCtx, stopExtra := context.WithCancel(ctx)
		defer stopExtra()
		keepWP3Lease(t, extraCtx, c, extra, ss)
		slot, err := sch.RegisterResource(ctx, extra.ExecutorId, controlledResource, "wp4-extra", extra.ExecutorId)
		must(t, err)
		must(t, sch.SetHealth(ctx, slot, "HEALTHY"))
		other := generateSequence(t, ctx, db, "wp4-mixed-extra", makeSequencePlan(1, 1, "wp4-extra"))
		env := envID(t, ctx, db, other)
		for ordinal := range 3 {
			at := time.Now()
			_, err = sch.Allocate(ctx, scheduler.Candidate{Job: other, Environment: env, Resource: slot, Executor: extra.ExecutorId, Epoch: ss.SessionEpoch, Ordinal: ordinal})
			must(t, err)
			batch, _, err := store.ClaimBatch(ctx, "wp4-extra", 1, time.Minute)
			must(t, err)
			if len(batch) != 1 || batch[0].ManifestID != other {
				t.Fatal(batch)
			}
			_, _, err = store.SettleBatch(ctx, []outbox.Observation{{Ownership: batch[0].Ownership, Outcome: outbox.ObservedRouted}})
			must(t, err)
			id := authIdentity(extra, ss)
			var r *pb.ReportExecutionRequest
			must(t, mixedTry(ctx, &nextVersionStats, func(call context.Context) error {
				var e error
				r, e = prepareReport(call, c, id, batch[0], int64(10_000+ordinal))
				return e
			}))
			k := &pb.ResourceAccessRequest{Session: id, JobId: other, ExecutionUnitId: r.Report.ExecutionUnitId, AttemptId: r.Report.AttemptId, ResourceId: slot, ResourceFencingToken: 1, LaunchId: r.Report.LaunchId}
			must(t, mixedTry(ctx, &nextVersionStats, func(call context.Context) error { _, e := c.AccessResource(call, k); return e }))
			r = caseReport(t, r, []string{"PASS"}, "")
			must(t, mixedTry(ctx, &nextVersionStats, func(call context.Context) error { _, e := c.ReportExecution(call, r); return e }))
			must(t, mixedTry(ctx, &nextVersionStats, func(call context.Context) error {
				_, e := c.ReportStopEvidence(call, safetyRequest(t, id, safetyFact(r.Report)))
				return e
			}))
			must(t, svc.settleControlledResource(ctx, other, env, slot))
			t.Logf("mixed ordinal %d settled in %s", ordinal, time.Since(at))
		}
		must(t, aggregation.FinalizeJob(ctx, db, other))
		p, err := aggregation.New(db).Progress(ctx, other)
		must(t, err)
		if p.Status != "COMPLETED" {
			t.Fatal(p)
		}
	})
	workers.Wait()
	end := time.Since(start)
	close(finishedMeasure)
	if modeArchive == "worker" {
		var cold, hot, afterAttempt, throughAttempt int
		must(t, db.QueryRowContext(ctx, `SELECT (SELECT COUNT(*) FROM archived_case_result_history),
 (SELECT COUNT(*) FROM case_result_history h JOIN resource_safety_settlements z ON z.attempt_id=h.attempt_id
  WHERE z.settled_at<TIMESTAMPADD(DAY,-30,UTC_TIMESTAMP(6))),after_attempt_id,through_attempt_id
 FROM case_history_archive_checkpoint WHERE singleton=1`).Scan(&cold, &hot, &afterAttempt, &throughAttempt))
		evidence(t, dir, "formal-archive-worker", map[string]any{"cold_at_start": coldAtStart, "cold_at_end": cold, "eligible_hot_at_end": hot,
			"checkpoint_after": afterAttempt, "checkpoint_through": throughAttempt, "measurement_seconds": end.Seconds(), "synthetic_retention_fixture": true})
		if cold <= coldAtStart || cold+hot != 30000 {
			t.Fatalf("正式归档 Worker 未推进或历史数量异常: start=%d cold=%d hot=%d", coldAtStart, cold, hot)
		}
	}
	close(stopPoolSample)
	evidence(t, dir, "wp2-pool-samples", <-poolSamples)
	profileAfter := stage10Snapshot(t, ctx, dir, "after", db)
	if profileAfter != nil {
		for key, count := range profileAfter {
			if key != "Threads_connected" {
				profileAfter[key] = count - profileBefore[key]
			}
		}
		evidence(t, dir, "mysql-window-status", profileAfter)
	}
	stage10Explain(t, ctx, dir, db, keys[0].Session.ExecutorId)
	invalid := proto.CloneOf(keys[0])
	invalid.ResourceFencingToken++
	_, err = clients[0].AccessResource(ctx, invalid)
	expectControl(t, err, codes.FailedPrecondition)
	after := mysqlCounters(t, ctx, db)
	finalPool := db.Stats()
	finalLeasePool := leaseDB.Stats()
	cancelled, changes := 0, 0
	for i, stop := range localStops {
		if stop != nil {
			cancelled++
		}
		changes += controlChanges[i]
	}
	evidence(t, dir, "stage10-wp2-pools", map[string]any{"mode": mode, "main_before": pool, "main_after": finalPool,
		"lease_before": leasePool, "lease_after": finalLeasePool, "same_pool": db == leaseDB, "control_slots": cap(svc.controlGate), "heartbeat_slots": cap(svc.heartbeatGate), "renewal_slots": cap(svc.renewalGate),
		"local_cancellations": cancelled, "control_changes": changes, "logical_renewals": 2 * n,
		"lease_waits": finalLeasePool.WaitCount - leasePool.WaitCount, "lease_wait_us": (finalLeasePool.WaitDuration - leasePool.WaitDuration).Microseconds()})
	var active, expiredResources, expiredNodes, epochChanged, mismatches int
	must(t, db.QueryRowContext(ctx, `SELECT COUNT(*),SUM(e.lease_until<=UTC_TIMESTAMP(6)),
 SUM(n.lease_until<=UTC_TIMESTAMP(6)),SUM(n.session_epoch<>1),
 SUM(NOT (e.environment_run_id=l.environment_run_id AND l.environment_run_id=u.environment_run_id AND
 e.executor_id=a.executor_id AND a.executor_session_epoch=l.session_epoch AND a.resource_fencing_token=e.fencing_token AND
 g.launch_id=op.launch_id AND op.cleaned_at IS NULL AND e.state='OCCUPIED' AND a.status='AUTHORIZED'))
 FROM execution_units u JOIN execution_attempts a ON a.id=u.current_attempt_id
 JOIN environment_resources e ON e.id=a.resource_id JOIN resource_leases l ON l.resource_id=e.id AND l.fencing_token=e.fencing_token
 JOIN executor_nodes n ON n.id=a.executor_id JOIN execution_start_grants g ON g.attempt_id=a.id
 JOIN controlled_resource_operations op ON op.attempt_id=a.id WHERE u.job_id=?`, job).
		Scan(&active, &expiredResources, &expiredNodes, &epochChanged, &mismatches))
	unique, twice := 0, 0
	for _, count := range renewals {
		if count > 0 {
			unique++
		}
		if count == 2 {
			twice++
		}
	}
	evidence(t, dir, "wp4-active-resource-renewal", map[string]any{"logical_sessions": n, "active_resources": active, "grpc_connections": len(clients),
		"window_seconds": end.Seconds(), "heartbeats": heartStats.record(), "control": controlStats.record(), "renewals": renewalStats.record(),
		"mixed_business_rpc": nextVersionStats.record(), "renewed_unique": unique, "renewed_twice": twice, "expired_nodes": expiredNodes,
		"expired_resources": expiredResources, "epoch_changed": epochChanged, "identity_mismatches": mismatches, "future_token_rejected": true,
		"pool_waits": finalPool.WaitCount - pool.WaitCount, "pool_wait_us": (finalPool.WaitDuration - pool.WaitDuration).Microseconds(),
		"row_lock_waits": after["Innodb_row_lock_waits"] - before["Innodb_row_lock_waits"], "row_lock_ms": after["Innodb_row_lock_time"] - before["Innodb_row_lock_time"],
		"setup": setup.record(), "warmup_heartbeats": warmHeartStats.record(), "resource_lease_seconds": 900, "isolated_fixture_resources_disposed_by_teardown": true})
	if wp3 {
		evidence(t, dir, "session-identities", wp3Identities(nodes))
		evidence(t, dir, "renewal-identities", renewalResults)
		wp3CenterSessions(t, ctx, db, dir, n)
	}
	if soak > 0 || wp1 {
		if active == n && cancelled == 0 && expiredResources+expiredNodes+epochChanged+mismatches == 0 && wp3Lost(nodes) == 0 {
			wp3Settle(t, ctx, db, svc, clients[:], dir, job, envs, keys, initialReports)
		}
		if span > 900*time.Second {
			for i, r := range renewalResults {
				if r.Crossed == 0 || r.Due != r.Confirmed || r.NotDue != 1 {
					t.Fatalf("跨租约或续期机会未收敛，身份 %d: %+v", i, r)
				}
			}
		}
	}
	stopHearts()
	heartbeats.Wait()
	if soak > 0 {
		runtime.GC()
	}
	if active != n || unique != n || (soak == 0 && twice != n) || cancelled != 0 || wp3Lost(nodes) != 0 || expiredResources+expiredNodes+epochChanged+mismatches != 0 {
		t.Fatal(active, unique, twice, expiredResources, expiredNodes, epochChanged, mismatches)
	}
}
