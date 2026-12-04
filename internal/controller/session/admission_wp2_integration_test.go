package session

import (
	"context"
	"database/sql"
	"testing"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/controller/scheduler"
	"github.com/gemhr/TaskMesh/internal/platform/mysql"
	"google.golang.org/grpc/codes"
)

func TestStage10AdmissionIsolation(t *testing.T) {
	ctx, db, dir := real(t)
	cfg, err := mysql.FromEnv()
	must(t, err)
	cfg.MaxOpen, cfg.MaxIdle = LeasePoolOpen, LeasePoolIdle
	lease, err := mysql.Open(ctx, cfg)
	must(t, err)
	defer lease.Close()
	service := NewWithLeasePool(db, lease)
	c := client(t, serveFixture(t, ctx, service))
	r := request("wp2-admission-owner", 1)
	owner, err := c.RegisterExecutor(ctx, r)
	must(t, err)
	neighbor := request("wp2-admission-heart", 1)
	other, err := c.RegisterExecutor(ctx, neighbor)
	must(t, err)
	id := authIdentity(r, owner)
	job, _ := controlledPlan(t, ctx, db, "admission-reservation", 1, 1)
	env := envID(t, ctx, db, job)
	catalog := scheduler.New(db)
	resource, err := catalog.RegisterResource(ctx, "admission-reservation", controlledResource, "admission-reservation", id.ExecutorId)
	must(t, err)
	must(t, catalog.SetHealth(ctx, resource, "HEALTHY"))
	report, key := boundResource(t, ctx, db, c, id, job, env, resource, 1)
	_, err = c.AccessResource(ctx, key)
	must(t, err)
	key.Renew = true

	// 占用同一 main Pool 的所有连接，让普通控制真实等待连接，同时继续心跳及续期。
	held := make([]*sql.Conn, db.Stats().MaxOpenConnections)
	for i := range held {
		held[i], err = db.Conn(ctx)
		must(t, err)
		defer held[i].Close()
	}
	controlReq := &pb.ExecutionControlRequest{Session: id, BoundedScan: true, Limit: 100, PriorityAttemptIds: []int64{key.AttemptId}}
	pressure, cancelPressure := context.WithCancel(ctx)
	defer cancelPressure()
	readers := make(chan error, cap(service.controlGate))
	for range cap(service.controlGate) {
		go func() { _, err := c.GetExecutionControl(pressure, controlReq); readers <- err }()
	}
	wait(t, ctx, time.Second, func() bool {
		// DBStats 证明真实连接等待；已进入控制配额的请求也阻止额外普通读。
		return len(service.controlGate) == cap(service.controlGate) && db.Stats().WaitCount >= int64(cap(service.controlGate))
	})
	_, err = c.GetExecutionControl(ctx, controlReq)
	expectControl(t, err, codes.ResourceExhausted)
	at := time.Now()
	_, err = c.Heartbeat(ctx, heart(neighbor, other))
	must(t, err)
	heartUS := time.Since(at).Microseconds()
	at = time.Now()
	renewed, err := c.AccessResource(ctx, key)
	must(t, err)
	renewUS := time.Since(at).Microseconds()
	cancelPressure()
	for range cap(service.controlGate) {
		expectControl(t, <-readers, codes.Canceled)
	}
	for _, conn := range held {
		must(t, conn.Close())
	}
	wait(t, ctx, time.Second, func() bool { return len(service.controlGate) == 0 })
	_, err = c.GetExecutionControl(ctx, controlReq)
	must(t, err)

	// 实际锁等待占满续期配额。独立节点的心跳仍可使用自己的额度和连接。
	guard, err := db.BeginTx(ctx, nil)
	must(t, err)
	defer guard.Rollback()
	var locked int64
	must(t, guard.QueryRowContext(ctx, "SELECT id FROM environment_resources WHERE id=? FOR UPDATE", resource).Scan(&locked))
	writers := make(chan error, cap(service.renewalGate))
	for range cap(service.renewalGate) {
		go func() { _, err := c.AccessResource(ctx, key); writers <- err }()
	}
	wait(t, ctx, time.Second, func() bool { return len(service.renewalGate) == cap(service.renewalGate) })
	_, err = c.AccessResource(ctx, key)
	expectControl(t, err, codes.ResourceExhausted)
	_, err = c.Heartbeat(ctx, heart(neighbor, other))
	must(t, err)
	must(t, guard.Rollback())
	for range cap(service.renewalGate) {
		must(t, <-writers)
	}
	_, err = c.ReportExecution(ctx, report)
	must(t, err)
	_, err = c.ReportStopEvidence(ctx, safetyRequest(t, id, safetyFact(report.Report)))
	must(t, err)
	must(t, service.settleControlledResource(ctx, job, env, resource))
	var safe bool
	must(t, db.QueryRowContext(ctx, "SELECT state='AVAILABLE' AND environment_run_id IS NULL FROM environment_resources WHERE id=?", resource).Scan(&safe))
	if !safe {
		t.Fatal("T8/T10 后资源未结算")
	}
	evidence(t, dir, "admission-isolation", map[string]any{"control_gate": cap(service.controlGate), "renewal_gate": cap(service.renewalGate),
		"heartbeat_us_during_main_saturation": heartUS, "renew_us_during_main_saturation": renewUS,
		"confirmed_remaining_ms": renewed.GetLeaseRemainingMs(), "t8_t10_released": safe, "main": db.Stats(), "lease": lease.Stats()})
}
