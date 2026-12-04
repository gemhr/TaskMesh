package session

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/controller/generation"
	"github.com/gemhr/TaskMesh/internal/controller/jobstop"
	"github.com/gemhr/TaskMesh/internal/controller/outbox"
	"github.com/gemhr/TaskMesh/internal/controller/scheduler"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func controlledPlan(t *testing.T, ctx context.Context, db *sql.DB, key string, n, versions int) (int64, generation.Plan) {
	t.Helper()
	p := generation.Plan{Environments: make([]generation.EnvironmentPlan, n)}
	for i := range p.Environments {
		version := []string{"controlled-v1", "controlled-v2", "controlled-v3"}
		p.Environments[i] = generation.EnvironmentPlan{ResourceType: controlledResource, Capability: key, Source: "CI", Versions: version[:versions]}
	}
	g := generation.New(db)
	job, err := g.Accept(ctx, "stage9-wp2", key, p)
	must(t, err)
	must(t, g.Initialize(ctx, job, p, 120))
	_, err = g.GenerateJob(ctx, db, job, generation.PipelineOptions{Workers: 2, QueueCapacity: 2, Lease: time.Minute})
	must(t, err)
	return job, p
}

func TestControlledResourceDatabaseUnavailableWP4(t *testing.T) {
	ctx, db, dir := real(t)
	service := New(db)
	c := client(t, serveFixture(t, ctx, service))
	reg := request("wp4-database-offline", 1)
	session, err := c.RegisterExecutor(ctx, reg)
	must(t, err)
	job, _ := controlledPlan(t, ctx, db, "wp4-database-offline", 1, 1)
	env := envID(t, ctx, db, job)
	catalog := scheduler.New(db)
	rid, err := catalog.RegisterResource(ctx, "wp4-database-offline", controlledResource, "wp4-database-offline", reg.ExecutorId)
	must(t, err)
	must(t, catalog.SetHealth(ctx, rid, "HEALTHY"))
	_, key := boundResource(t, ctx, db, c, authIdentity(reg, session), job, env, rid, 1)
	brokerName := os.Getenv("TASKMESH_SESSION_BROKER")
	if !strings.HasPrefix(brokerName, "tm-stage9-wp3-") || !strings.HasSuffix(brokerName, "-rabbitmq-1") {
		t.Fatal("requires Stage9 isolated project", brokerName)
	}
	mysqlName := strings.TrimSuffix(brokerName, "-rabbitmq-1") + "-mysql-1"
	run := func(verb string) {
		t.Helper()
		cmdCtx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		raw, err := exec.CommandContext(cmdCtx, "docker", verb, mysqlName).CombinedOutput()
		if err != nil {
			t.Fatalf("docker %s: %v %s", verb, err, raw)
		}
	}
	run("pause")
	paused := true
	defer func() {
		if paused {
			run("unpause")
		}
	}()
	call, cancel := context.WithTimeout(ctx, 350*time.Millisecond)
	reply, rejected := c.AccessResource(call, key)
	cancel()
	run("unpause")
	paused = false
	if status.Code(rejected) != codes.DeadlineExceeded || reply != nil {
		t.Fatal(reply, rejected)
	}
	var effects int
	must(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM controlled_resource_operations WHERE attempt_id=?", key.AttemptId).Scan(&effects))
	if effects != 0 {
		t.Fatal("unexpected persisted effect during unavailable database", effects)
	}
	evidence(t, dir, "wp4-resource-database-unavailable", map[string]any{"attempt": key.AttemptId, "rpc": status.Code(rejected).String(), "durable_effects": effects, "fault": "isolated MySQL container pause/unpause"})
}

func boundResource(t *testing.T, ctx context.Context, db *sql.DB, c pb.ExecutorControlClient, session *pb.SessionIdentity, job, env, rid, seq int64) (*pb.ReportExecutionRequest, *pb.ResourceAccessRequest) {
	t.Helper()
	b, err := scheduler.New(db).Allocate(ctx, scheduler.Candidate{Job: job, Environment: env, Resource: rid, Executor: session.ExecutorId, Epoch: session.SessionEpoch})
	must(t, err)
	store := outbox.NewResourceStore(db)
	commands, _, err := store.ClaimBatch(ctx, "wp2-fixture", 1, time.Minute)
	must(t, err)
	if len(commands) != 1 || commands[0].MessageID != b.MessageID {
		t.Fatal(b, commands)
	}
	r, err := prepareReport(ctx, c, session, commands[0], seq)
	must(t, err)
	_, _, err = store.SettleBatch(ctx, []outbox.Observation{{Ownership: commands[0].Ownership, Outcome: outbox.ObservedRouted}})
	must(t, err)
	x := r.Report
	return r, &pb.ResourceAccessRequest{Session: session, JobId: job, ExecutionUnitId: x.ExecutionUnitId, AttemptId: x.AttemptId,
		ResourceId: rid, ResourceFencingToken: b.Token, LaunchId: x.LaunchId}
}

type dropResourceAccess struct {
	*Service
	armed atomic.Bool
}

func (s *dropResourceAccess) AccessResource(ctx context.Context, r *pb.ResourceAccessRequest) (*pb.ResourceAccessReceipt, error) {
	ack, err := s.Service.AccessResource(ctx, r)
	if err == nil && s.armed.CompareAndSwap(true, false) {
		return nil, status.Error(codes.Unavailable, "fixture suppressed committed device reply")
	}
	return ack, err
}

func TestControlledResourceMatrix(t *testing.T) {
	ctx, db, dir := real(t)
	service := New(db)
	service.resourceLeaseSeconds = 2
	fault := &dropResourceAccess{Service: service}
	c := client(t, serveFixture(t, ctx, fault))
	reg := request("wp2-controlled", 1)
	registered, err := c.RegisterExecutor(ctx, reg)
	must(t, err)
	keepWP3Lease(t, ctx, c, reg, registered)
	id := authIdentity(reg, registered)
	job, _ := controlledPlan(t, ctx, db, "matrix", 1, 1)
	env := envID(t, ctx, db, job)
	schedulerService := scheduler.New(db)
	rid, err := schedulerService.RegisterResource(ctx, "controlled-1", controlledResource, "matrix", id.ExecutorId)
	must(t, err)
	must(t, schedulerService.SetHealth(ctx, rid, "HEALTHY"))
	report, key := boundResource(t, ctx, db, c, id, job, env, rid, 1)
	for _, alter := range []func(*pb.ResourceAccessRequest){
		func(a *pb.ResourceAccessRequest) { a.ResourceId++ },
		func(a *pb.ResourceAccessRequest) { a.ResourceFencingToken++ },
		func(a *pb.ResourceAccessRequest) { a.AttemptId++ },
		func(a *pb.ResourceAccessRequest) { a.LaunchId = "abcdef0123456789abcdef0123456789" },
		func(a *pb.ResourceAccessRequest) { a.Renew = true },
	} {
		bad := proto.CloneOf(key)
		alter(bad)
		_, err = c.AccessResource(ctx, bad)
		expectControl(t, err, codes.FailedPrecondition)
	}
	fault.armed.Store(true)
	_, err = c.AccessResource(ctx, key)
	expectControl(t, err, codes.Unavailable)
	_, err = c.AccessResource(ctx, key)
	must(t, err)
	renew := proto.CloneOf(key)
	renew.Renew = true
	_, err = db.ExecContext(ctx, "UPDATE environment_resources SET lease_until=TIMESTAMPADD(SECOND,2,UTC_TIMESTAMP(6)) WHERE id=?", rid)
	must(t, err)
	startedRenewal := time.Now()
	for range 3 {
		time.Sleep(1100 * time.Millisecond)
		v, e := c.AccessResource(ctx, renew)
		must(t, e)
		if v.LeaseRemainingMs < 1900 || v.LeaseRemainingMs > 2000 {
			t.Fatal(v)
		}
	}
	if time.Since(startedRenewal) <= 3*time.Second {
		t.Fatal("did not cross the initial lease deadline")
	}
	_, err = c.ReportExecution(ctx, report)
	must(t, err)
	must(t, service.settleControlledResource(ctx, job, env, rid))
	var held bool
	must(t, db.QueryRowContext(ctx, "SELECT state='OCCUPIED' FROM environment_resources WHERE id=?", rid).Scan(&held))
	if !held {
		t.Fatal("T8 alone released the occupation")
	}
	proof := safetyRequest(t, id, safetyFact(report.Report))
	ack, err := c.ReportStopEvidence(ctx, proof)
	must(t, err)
	if ack.Decision != "RESOURCE_PENDING" {
		t.Fatal(ack)
	}
	must(t, service.settleControlledResource(ctx, job, env, rid))
	must(t, service.settleControlledResource(ctx, job, env, rid))
	must(t, db.QueryRowContext(ctx, "SELECT state='AVAILABLE' FROM environment_resources WHERE id=?", rid).Scan(&held))
	if !held {
		t.Fatal("device remained occupied after dual evidence")
	}
	replay, err := c.ReportStopEvidence(ctx, proof)
	must(t, err)
	if !replay.Replayed {
		t.Fatal(replay)
	}
	conflicting := safetyFact(report.Report)
	conflicting.Observation.PID++
	_, err = c.ReportStopEvidence(ctx, safetyRequest(t, id, conflicting))
	expectControl(t, err, codes.AlreadyExists)

	nextJob, _ := controlledPlan(t, ctx, db, "next", 1, 3)
	nextEnv := envID(t, ctx, db, nextJob)
	_, err = db.ExecContext(ctx, "UPDATE environment_resources SET capability='next' WHERE id=?", rid)
	must(t, err)
	nextReport, next := boundResource(t, ctx, db, c, id, nextJob, nextEnv, rid, 2)
	if next.ResourceFencingToken != key.ResourceFencingToken+1 {
		t.Fatal(next)
	}
	_, err = c.AccessResource(ctx, key)
	expectControl(t, err, codes.FailedPrecondition)
	wrong := proto.CloneOf(next)
	wrong.ResourceFencingToken--
	_, err = c.AccessResource(ctx, wrong)
	expectControl(t, err, codes.FailedPrecondition)
	_, err = c.ReportStopEvidence(ctx, proof)
	must(t, err)
	_, err = c.AccessResource(ctx, next)
	must(t, err)
	_, err = c.ReportStopEvidence(ctx, safetyRequest(t, id, safetyFact(nextReport.Report)))
	must(t, err)
	must(t, service.settleControlledResource(ctx, nextJob, nextEnv, rid))
	_, err = c.ReportExecution(ctx, nextReport)
	must(t, err)
	must(t, service.settleControlledResource(ctx, nextJob, nextEnv, rid))
	must(t, db.QueryRowContext(ctx, "SELECT environment_run_id=? AND fencing_token=2 AND state='OCCUPIED' FROM environment_resources WHERE id=?", nextEnv, rid).Scan(&held))
	if !held {
		t.Fatal("non-final version released the environment")
	}
	_, err = c.AccessResource(ctx, next)
	expectControl(t, err, codes.FailedPrecondition)
	_, err = jobstop.New(db).Cancel(ctx, nextJob, "finish", "whole environment stop")
	must(t, err)
	must(t, service.settleControlledResource(ctx, nextJob, nextEnv, rid))
	var operations, cleaned, proofs, matching int
	must(t, db.QueryRowContext(ctx, "SELECT COUNT(*),COUNT(cleaned_at) FROM controlled_resource_operations").Scan(&operations, &cleaned))
	must(t, db.QueryRowContext(ctx, "SELECT COUNT(*),SUM(digest=UNHEX(SHA2(body,256))) FROM resource_safety_settlements").Scan(&proofs, &matching))
	if operations != 2 || cleaned != 2 || proofs != 2 || matching != 2 {
		t.Fatal(operations, cleaned, proofs, matching)
	}
	unstartedJob, _ := controlledPlan(t, ctx, db, "unstarted", 1, 1)
	unstartedEnv := envID(t, ctx, db, unstartedJob)
	unguarded, err := schedulerService.RegisterResource(ctx, "controlled-2", controlledResource, "unstarted", id.ExecutorId)
	must(t, err)
	must(t, schedulerService.SetHealth(ctx, unguarded, "HEALTHY"))
	unstarted, err := schedulerService.Allocate(ctx, scheduler.Candidate{Job: unstartedJob, Environment: unstartedEnv, Resource: unguarded, Executor: id.ExecutorId, Epoch: id.SessionEpoch})
	must(t, err)
	_, err = jobstop.New(db).Cancel(ctx, unstartedJob, "unstarted", "stop before grant")
	must(t, err)
	go jobstop.New(db).RunSweep(ctx, slog.New(slog.NewTextHandler(io.Discard, nil)))
	wait(t, ctx, 4*time.Second, func() bool {
		var state string
		must(t, db.QueryRowContext(ctx, "SELECT status FROM execution_attempts WHERE id=?", unstarted.Attempt).Scan(&state))
		return state == "REVOKED"
	})
	must(t, service.settleControlledResource(ctx, unstartedJob, unstartedEnv, unguarded))
	var noOperation bool
	must(t, db.QueryRowContext(ctx, `SELECT r.state='AVAILABLE' AND EXISTS(SELECT 1 FROM resource_safety_settlements WHERE attempt_id=?)
 AND NOT EXISTS(SELECT 1 FROM controlled_resource_operations WHERE attempt_id=?) FROM environment_resources r WHERE r.id=?`,
		unstarted.Attempt, unstarted.Attempt, unguarded).Scan(&noOperation))
	if !noOperation {
		t.Fatal("resource without T7 did not settle correctly")
	}
	leaseReg := request("wp2-expired-controlled", 1)
	oldSession, err := c.RegisterExecutor(ctx, leaseReg)
	must(t, err)
	oldIdentity := authIdentity(leaseReg, oldSession)
	expireJob, _ := controlledPlan(t, ctx, db, "expire", 1, 1)
	expireEnv := envID(t, ctx, db, expireJob)
	expiring, err := schedulerService.RegisterResource(ctx, "controlled-3", controlledResource, "expire", oldIdentity.ExecutorId)
	must(t, err)
	must(t, schedulerService.SetHealth(ctx, expiring, "HEALTHY"))
	_, expired := boundResource(t, ctx, db, c, oldIdentity, expireJob, expireEnv, expiring, 1)
	_, err = c.AccessResource(ctx, expired)
	must(t, err)
	_, err = db.ExecContext(ctx, "UPDATE environment_resources SET lease_until=TIMESTAMPADD(MICROSECOND,150000,UTC_TIMESTAMP(6)) WHERE id=?", expiring)
	must(t, err)
	go schedulerService.Run(ctx, slog.New(slog.NewTextHandler(io.Discard, nil)))
	wait(t, ctx, 4*time.Second, func() bool {
		var quarantined bool
		must(t, db.QueryRowContext(ctx, "SELECT state='QUARANTINED' AND environment_run_id=? AND fencing_token=1 FROM environment_resources WHERE id=?", expireEnv, expiring).Scan(&quarantined))
		return quarantined
	})
	expired.Renew = true
	_, err = c.AccessResource(ctx, expired)
	expectControl(t, err, codes.FailedPrecondition)
	_, err = db.ExecContext(ctx, "UPDATE executor_nodes SET lease_until=UTC_TIMESTAMP(6) WHERE id=?", oldIdentity.ExecutorId)
	must(t, err)
	newReg := request(oldIdentity.ExecutorId, 2)
	newReg.VolumeId = oldIdentity.VolumeId
	newSession, err := c.RegisterExecutor(ctx, newReg)
	must(t, err)
	_, err = c.AccessResource(ctx, expired)
	expectControl(t, err, codes.FailedPrecondition)
	expired.Session = authIdentity(newReg, newSession)
	_, err = c.AccessResource(ctx, expired)
	expectControl(t, err, codes.FailedPrecondition)
	var stillFrozen bool
	must(t, db.QueryRowContext(ctx, "SELECT state='QUARANTINED' AND environment_run_id=? FROM environment_resources WHERE id=?", expireEnv, expiring).Scan(&stillFrozen))
	if !stillFrozen {
		t.Fatal("late renewal released quarantine")
	}
	evidence(t, dir, "controlled-matrix", map[string]any{"device_operations": operations, "rollback_response_replay": true, "never_granted_released": noOperation, "cleaned": cleaned, "resource_proofs": proofs, "identity_rejections": 7,
		"lease_renewals": 3, "test_lease_seconds": 2, "expired_quarantine": stillFrozen, "new_session_denied": true, "old_token": key.ResourceFencingToken, "new_token": next.ResourceFencingToken, "intermediate_held": held,
		"stable_device": fmt.Sprintf("%d", rid), "after_linux_then_t8": true, "after_t8_then_linux": true})
}
