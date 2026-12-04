package session

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/controller/generation"
	"github.com/gemhr/TaskMesh/internal/controller/jobstop"
	"github.com/gemhr/TaskMesh/internal/controller/scheduler"
	"github.com/gemhr/TaskMesh/internal/platform/broker"
	"github.com/gemhr/TaskMesh/internal/platform/journal"
	"google.golang.org/grpc/codes"
	"path/filepath"
)

func versionPlan(t *testing.T, ctx context.Context, db *sql.DB, key, capability string, n int, generate bool) (int64, generation.Plan) {
	t.Helper()
	plan := generation.Plan{Environments: make([]generation.EnvironmentPlan, n)}
	for i := range plan.Environments {
		plan.Environments[i] = generation.EnvironmentPlan{ResourceType: "bb", Capability: capability, Source: "CI", Versions: []string{"asset:v1", "asset:v2", "asset:v3"}}
	}
	g := generation.New(db)
	job, err := g.Accept(ctx, "scheduler-wp1", key, plan)
	must(t, err)
	must(t, g.Initialize(ctx, job, plan, 120))
	if generate {
		_, err = g.GenerateJob(ctx, db, job, generation.PipelineOptions{Workers: 2, QueueCapacity: 2, Lease: time.Minute})
		must(t, err)
	}
	return job, plan
}

func envID(t *testing.T, ctx context.Context, db *sql.DB, job int64) int64 {
	t.Helper()
	var n int64
	must(t, db.QueryRowContext(ctx, "SELECT MIN(id) FROM environment_runs WHERE job_id=?", job).Scan(&n))
	return n
}

func addResource(t *testing.T, ctx context.Context, db *sql.DB, key, capability, executor, health string) int64 {
	t.Helper()
	res, err := db.ExecContext(ctx, "INSERT INTO environment_resources(resource_key,resource_type,capability,executor_id,health) VALUES(?,'bb',?,?,?)", key, capability, executor, health)
	must(t, err)
	id, err := res.LastInsertId()
	must(t, err)
	return id
}

func TestSchedulerWP1Real(t *testing.T) {
	ctx, db, dir := real(t)
	service := scheduler.New(db)
	site := serveFixture(t, ctx, New(db))
	c := client(t, site)
	r := request("stage9-wp1-model-b", 1)
	jr, err := journal.OpenReceiver(ctx, journal.Config{Path: filepath.Join(dir, "resource.sqlite"), ExecutorID: r.ExecutorId})
	must(t, err)
	defer jr.Close()
	r.VolumeId = jr.VolumeID()
	s, err := c.RegisterExecutor(ctx, r)
	must(t, err)
	keepWP3Lease(t, ctx, c, r, s)
	auth := authIdentity(r, s)
	conn, err := broker.Dial(ctx, 5*time.Second)
	must(t, err)
	defer conn.Close()
	ch, err := conn.Channel()
	must(t, err)
	defer ch.Close()
	queue, err := broker.Declare(ch, r.ExecutorId)
	must(t, err)
	_, _ = versionPlan(t, ctx, db, "head-no-match", "missing", 12, true)
	contenders, _ := versionPlan(t, ctx, db, "contenders", "one", 20, true)
	parallel, _ := versionPlan(t, ctx, db, "parallel", "many", 3, true)
	early, _ := versionPlan(t, ctx, db, "early", "early", 1, false)
	stopped, _ := versionPlan(t, ctx, db, "stopped", "stop", 1, true)
	planner, _ := versionPlan(t, ctx, db, "planner", "stop", 1, false)
	g := generation.New(db)
	claim, err := g.Claim(ctx, planner, "planner", time.Minute)
	must(t, err)
	_, err = g.FailPermanently(ctx, planner, "permanent", "required batch failure", &claim)
	must(t, err)
	_, err = jobstop.New(db).Cancel(ctx, stopped, "stop-first", "stop before allocation")
	must(t, err)
	single, err := service.RegisterResource(ctx, "one", "bb", "one", r.ExecutorId)
	must(t, err)
	bad := addResource(t, ctx, db, "bad", "one", r.ExecutorId, "UNHEALTHY")
	for i := range 3 {
		addResource(t, ctx, db, fmt.Sprintf("parallel-%d", i), "many", r.ExecutorId, "UNKNOWN")
	}
	addResource(t, ctx, db, "early", "early", r.ExecutorId, "HEALTHY")
	stopResource := addResource(t, ctx, db, "stop", "stop", r.ExecutorId, "HEALTHY")
	for _, job := range []int64{stopped, planner} {
		_, err := service.Allocate(ctx, scheduler.Candidate{Job: job, Environment: envID(t, ctx, db, job), Resource: stopResource, Executor: r.ExecutorId, Epoch: s.SessionEpoch})
		if !errors.Is(err, scheduler.ErrIneligible) {
			t.Fatal(err)
		}
	}
	first := startStopController(t, ctx, dir, "resource-controller-first")
	socket, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	secondAddress := socket.Addr().String()
	must(t, socket.Close())
	second := spawn(t, ctx, dir, "resource-controller-second", "controller", "TASKMESH_GRPC_ADDR="+secondAddress)
	second.ready(t, ctx, `"msg":"service_started"`)
	must(t, service.SetHealth(ctx, single, "HEALTHY"))
	_, err = db.ExecContext(ctx, "UPDATE environment_resources SET health='HEALTHY' WHERE capability='many' AND executor_id=?", r.ExecutorId)
	must(t, err)
	wait(t, ctx, 12*time.Second, func() bool {
		var n int
		must(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM outbox_events o JOIN execution_attempts a ON a.id=o.attempt_id WHERE o.resource_dispatch=1 AND o.status='PUBLISHED' AND a.executor_id=?", r.ExecutorId).Scan(&n))
		return n == 4
	})
	var winner int64
	must(t, db.QueryRowContext(ctx, "SELECT environment_run_id FROM environment_resources WHERE id=?", single).Scan(&winner))
	b, err := service.Resolve(ctx, contenders, winner)
	must(t, err)
	repeated, err := service.Allocate(ctx, scheduler.Candidate{Job: contenders, Environment: winner, Resource: bad, Executor: r.ExecutorId, Epoch: s.SessionEpoch})
	must(t, err)
	if repeated != b || b.Token != 1 {
		t.Fatal(b, repeated)
	}
	// 持久 SQLite 收件后提交真实 gRPC 登记，随后实际 broker ACK。
	messages, err := ch.Consume(queue, "wp1-journal", false, false, false, false, nil)
	must(t, err)
	got := map[int64]bool{}
	for len(got) < 4 {
		select {
		case msg, ok := <-messages:
			if !ok {
				t.Fatal("resource consumer closed")
			}
			var env generation.Envelope
			must(t, json.Unmarshal(msg.Body, &env))
			if env.ResourceID <= 0 || env.ResourceToken != 1 || got[env.AttemptID] {
				t.Fatal(env)
			}
			got[env.AttemptID] = true
			_, _, e := jr.ReceiveBatch(ctx, s.SessionEpoch, []journal.Input{{MessageID: msg.MessageId, Body: msg.Body}})
			must(t, e)
			local, e := jr.Lookup(ctx, msg.MessageId)
			must(t, e)
			hash := sha256.Sum256(msg.Body)
			receipt := &pb.CommandReceipt{Session: auth, MessageId: msg.MessageId, AttemptId: env.AttemptID, ExecutionUnitId: env.UnitID, OriginalEpoch: env.Epoch, JournalSeq: local.Seq, BodySha256: hash[:]}
			response, e := c.RecordReceipt(ctx, receipt)
			must(t, e)
			if response.Kind != pb.ReceiptDecision_REGISTERED {
				t.Fatal(response)
			}
			_, e = c.AuthorizeStart(ctx, &pb.AuthorizeStartRequest{Receipt: receipt, RequestId: fmt.Sprintf("%032x", env.AttemptID)})
			expectControl(t, e, codes.FailedPrecondition)
			must(t, msg.Ack(false))
		case <-time.After(4 * time.Second):
			t.Fatal("missing confirmed resource command")
		}
	}
	_, err = jobstop.New(db).Cancel(ctx, contenders, "stop-after", "preserve committed allocation")
	must(t, err)
	first.kill(t)
	second.kill(t)
	startStopController(t, ctx, dir, "resource-controller-restart")
	wait(t, ctx, 4*time.Second, func() bool {
		var revoked bool
		must(t, db.QueryRowContext(ctx, "SELECT status='REVOKED' FROM execution_attempts WHERE id=?", b.Attempt).Scan(&revoked))
		return revoked
	})
	var held, wrong, earlyCount, choose, grants int
	must(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM environment_resources WHERE state='OCCUPIED' AND executor_id=?", r.ExecutorId).Scan(&held))
	must(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM resource_leases WHERE resource_id IN (?,?)", bad, stopResource).Scan(&wrong))
	must(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM execution_attempts a JOIN execution_units u ON u.id=a.execution_unit_id WHERE u.job_id=? OR u.version_ordinal>0", early).Scan(&earlyCount))
	must(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM resource_leases l JOIN environment_runs e ON e.id=l.environment_run_id WHERE e.job_id=?", parallel).Scan(&choose))
	must(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM execution_start_grants").Scan(&grants))
	if held != 4 || wrong != 0 || earlyCount != 0 || choose != 3 || grants != 0 {
		t.Fatal(held, wrong, earlyCount, choose, grants)
	}
	_, err = db.ExecContext(ctx, "UPDATE environment_resources SET lease_until=UTC_TIMESTAMP(6) WHERE id=?", single)
	must(t, err)
	wait(t, ctx, 4*time.Second, func() bool {
		var quarantined bool
		must(t, db.QueryRowContext(ctx, "SELECT state='QUARANTINED' AND fencing_token=1 AND environment_run_id=? FROM environment_resources WHERE id=?", winner, single).Scan(&quarantined))
		return quarantined
	})
	evidence(t, dir, "resource-functional", map[string]any{"controller_processes": 2, "expired_quarantined_with_binding": true, "attempts": got, "allocation_preserved": b, "occupied": held, "invalid": wrong + earlyCount + grants, "parallel": choose})
}
