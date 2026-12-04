package session

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/controller/aggregation"
	"github.com/gemhr/TaskMesh/internal/controller/outbox"
	"github.com/gemhr/TaskMesh/internal/controller/scheduler"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
)

func TestActiveResourceRenewalWP4(t *testing.T) {
	_, db, dir := real(t)
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Minute)
	defer cancel()
	n := 3000
	if os.Getenv("TASKMESH_WP4_LIMITED_RESOURCES") == "1" {
		n = 1000
	}
	svc := New(db)
	endpoint := serveFixture(t, ctx, svc)
	var clients [16]pb.ExecutorControlClient
	for i := range clients {
		clients[i] = client(t, endpoint)
	}
	plan := makeSequencePlan(n, 1, "renewal")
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
	sch := scheduler.New(db)
	heartCtx, stopHearts := context.WithCancel(ctx)
	var heartbeats sync.WaitGroup
	defer func() { stopHearts(); heartbeats.Wait() }()
	var warmHeartStats, heartStats, controlStats, renewalStats, nextVersionStats fleetSamples
	measure := make(chan struct{})
	sequenceFan(t, n, 5, func(i int) {
		c := clients[i%len(clients)]
		reg := request(fmt.Sprintf("wp4-active-%04d", i), 1)
		session, err := c.RegisterExecutor(ctx, reg)
		must(t, err)
		regs[i], sessions[i] = reg, session
		heartbeats.Go(func() {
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
			_, err = c.AccessResource(call, k)
			if err == nil {
				keys[i] = k
			}
			return err
		}))
	})
	pool := db.Stats()
	before := mysqlCounters(t, ctx, db)
	start := time.Now()
	close(measure)
	span := 65 * time.Second
	var workers sync.WaitGroup
	renewals := make([]int, n)
	for i, key := range keys {
		c := clients[i%len(clients)]
		workers.Go(func() {
			timer := time.NewTimer(time.Duration(i) * 2 * time.Second / time.Duration(n))
			defer timer.Stop()
			for range 100 {
				select {
				case <-ctx.Done():
					return
				case <-timer.C:
				}
				at := time.Now()
				if at.Sub(start) >= span {
					return
				}
				call, closeCall := context.WithTimeout(ctx, time.Second)
				_, err := c.GetExecutionControl(call, &pb.ExecutionControlRequest{Session: key.Session, BoundedScan: true, Limit: 100})
				closeCall()
				controlStats.save(err, at, false)
				timer.Reset(jitterFleet(2 * time.Second))
			}
		})
		workers.Go(func() {
			renew := proto.CloneOf(key)
			renew.Renew = true
			timer := time.NewTimer(time.Duration(i) * 30 * time.Second / time.Duration(n))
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
	workers.Go(func() {
		timer := time.NewTimer(20 * time.Second)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		// 在独立小 Job 上使用正式 T4 到 T10 和后继放行，不撤下已测的活跃资源。
		extra := request("wp4-active-extra", 1)
		c := clients[0]
		ss, err := c.RegisterExecutor(ctx, extra)
		must(t, err)
		keepWP3Lease(t, ctx, c, extra, ss)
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
	stopHearts()
	heartbeats.Wait()
	invalid := proto.CloneOf(keys[0])
	invalid.ResourceFencingToken++
	_, err = clients[0].AccessResource(ctx, invalid)
	expectControl(t, err, codes.FailedPrecondition)
	after := mysqlCounters(t, ctx, db)
	finalPool := db.Stats()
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
	if active != n || unique != n || twice != n || expiredResources+expiredNodes+epochChanged+mismatches != 0 {
		t.Fatal(active, unique, twice, expiredResources, expiredNodes, epochChanged, mismatches)
	}
}
