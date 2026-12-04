package session

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/controller/aggregation"
	"github.com/gemhr/TaskMesh/internal/controller/generation"
	"github.com/gemhr/TaskMesh/internal/controller/jobstop"
	"github.com/gemhr/TaskMesh/internal/controller/outbox"
	"github.com/gemhr/TaskMesh/internal/controller/scheduler"
	"github.com/gemhr/TaskMesh/internal/platform/result"
	"google.golang.org/grpc/codes"
)

func makeSequencePlan(n, cases int, cap string) generation.Plan {
	p := generation.Plan{Environments: make([]generation.EnvironmentPlan, n)}
	names := make([]string, cases)
	for j := range names {
		names[j] = fmt.Sprintf("case-%03d", j)
	}
	for i := range p.Environments {
		p.Environments[i] = generation.EnvironmentPlan{ResourceType: controlledResource, Capability: cap,
			Source: "CI", Versions: []string{"rev-1", "rev-2", "rev-3"}, Cases: names}
	}
	return p
}

func generateSequence(t *testing.T, ctx context.Context, db *sql.DB, name string, p generation.Plan) int64 {
	t.Helper()
	g := generation.New(db)
	id, err := g.Accept(ctx, "stage9-wp3", name, p)
	must(t, err)
	must(t, g.Initialize(ctx, id, p, 120))
	_, err = g.GenerateJob(ctx, db, id, generation.PipelineOptions{Workers: 2, QueueCapacity: 2, Lease: time.Minute})
	must(t, err)
	return id
}

func caseReport(t *testing.T, r *pb.ReportExecutionRequest, results []string, outcome string) *pb.ReportExecutionRequest {
	t.Helper()
	return resubmit(t, r, func(x *pb.ExecutionReport) {
		var body result.ExecutionResult
		must(t, json.Unmarshal(x.ResultBody, &body))
		body.CaseOutcomes = results
		if outcome != "" {
			body.Outcome = outcome
		}
		encoded, err := json.Marshal(body)
		must(t, err)
		digest := sha256.Sum256(encoded)
		x.ResultBody, x.ResultSha256 = encoded, digest[:]
	})
}

func TestEnvironmentSequenceMatrix(t *testing.T) {
	ctx, db, dir := real(t)
	s := New(db)
	c := client(t, serveFixture(t, ctx, s))
	reg := request("wp3-sequence-matrix", 1)
	live, err := c.RegisterExecutor(ctx, reg)
	must(t, err)
	keepWP3Lease(t, ctx, c, reg, live)
	identity := authIdentity(reg, live)
	sch := scheduler.New(db)
	sweeps, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		jobstop.New(db).RunSweep(sweeps, slog.New(slog.NewTextHandler(io.Discard, nil)))
	}()
	defer func() { cancel(); <-done }()
	var forms []map[string]any
	var seq int64
	for _, mode := range []string{"continue", "stop-policy", "infra", "gap-stop", "bound-stop"} {
		p := makeSequencePlan(1, 2, mode)
		p.Environments[0].StopOnCaseFailure = mode == "stop-policy"
		job := generateSequence(t, ctx, db, mode, p)
		env := envID(t, ctx, db, job)
		resource, err := sch.RegisterResource(ctx, mode, controlledResource, mode, identity.ExecutorId)
		must(t, err)
		must(t, sch.SetHealth(ctx, resource, "HEALTHY"))
		seq++
		first, old := boundResource(t, ctx, db, c, identity, job, env, resource, seq)
		_, err = c.AccessResource(ctx, old)
		must(t, err)
		outcomes := []string{"FAIL", "PASS"}
		outcome := ""
		if mode == "infra" {
			outcome = "TIMEOUT"
			outcomes = []string{"PASS"}
		}
		first = caseReport(t, first, outcomes, outcome)
		_, err = c.ReportExecution(ctx, first)
		must(t, err)
		must(t, s.settleControlledResource(ctx, job, env, resource))
		var pending int
		must(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM execution_units WHERE job_id=? AND version_ordinal>0 AND current_attempt_id IS NOT NULL", job).Scan(&pending))
		if pending != 0 {
			t.Fatal("successor before safety")
		}
		proof := safetyRequest(t, identity, safetyFact(first.Report))
		_, err = c.ReportStopEvidence(ctx, proof)
		must(t, err)
		must(t, s.settleControlledResource(ctx, job, env, resource))
		if mode == "gap-stop" || mode == "bound-stop" {
			var second int64
			if mode == "bound-stop" {
				binding, e := sch.Allocate(ctx, scheduler.Candidate{Job: job, Environment: env, Resource: resource, Executor: identity.ExecutorId, Epoch: identity.SessionEpoch, Ordinal: 1})
				must(t, e)
				second = binding.Attempt
			}
			_, err = jobstop.New(db).Cancel(ctx, job, "stop-gap", "stop during safe gap")
			must(t, err)
			if second != 0 {
				wait(t, ctx, 4*time.Second, func() bool {
					var state string
					must(t, db.QueryRowContext(ctx, "SELECT status FROM execution_attempts WHERE id=?", second).Scan(&state))
					return state == "REVOKED"
				})
			}
			must(t, s.settleControlledResource(ctx, job, env, resource))
		}
		if mode == "continue" {
			for ordinal := 1; ordinal <= 2; ordinal++ {
				// 用真实过期后的隔离状态验证仅能由前驱安全决定恢复，旧 Attempt 不能续期。
				if ordinal == 1 {
					_, err = db.ExecContext(ctx, "UPDATE environment_resources SET lease_until=TIMESTAMPADD(MICROSECOND,150000,UTC_TIMESTAMP(6)) WHERE id=?", resource)
					must(t, err)
					time.Sleep(250 * time.Millisecond)
					_, err = db.ExecContext(ctx, "UPDATE environment_resources SET state='QUARANTINED' WHERE id=? AND lease_until<=UTC_TIMESTAMP(6)", resource)
					must(t, err)
					old.Renew = true
					_, err = c.AccessResource(ctx, old)
					expectControl(t, err, codes.FailedPrecondition)
				}
				cand := scheduler.Candidate{Job: job, Environment: env, Resource: resource, Executor: identity.ExecutorId, Epoch: identity.SessionEpoch, Ordinal: ordinal}
				var group sync.WaitGroup
				var bindings [2]scheduler.Binding
				var faults [2]error
				for i := range bindings {
					group.Go(func() { bindings[i], faults[i] = sch.Allocate(ctx, cand) })
				}
				group.Wait()
				for _, err := range faults {
					must(t, err)
				}
				if bindings[0] != bindings[1] || bindings[0].Token != old.ResourceFencingToken {
					t.Fatal(bindings)
				}
				store := outbox.NewResourceStore(db)
				claims, _, err := store.ClaimBatch(ctx, "sequence-matrix", 1, time.Minute)
				must(t, err)
				if len(claims) != 1 || claims[0].AttemptID != bindings[0].Attempt {
					t.Fatal(claims)
				}
				seq++
				report, err := prepareReport(ctx, c, identity, claims[0], seq)
				must(t, err)
				_, _, err = store.SettleBatch(ctx, []outbox.Observation{{Ownership: claims[0].Ownership, Outcome: outbox.ObservedRouted}})
				must(t, err)
				key := &pb.ResourceAccessRequest{Session: identity, JobId: job, ExecutionUnitId: report.Report.ExecutionUnitId, AttemptId: report.Report.AttemptId,
					ResourceId: resource, ResourceFencingToken: bindings[0].Token, LaunchId: report.Report.LaunchId}
				_, err = c.AccessResource(ctx, key)
				must(t, err)
				_, err = c.ReportStopEvidence(ctx, proof)
				must(t, err)
				report = caseReport(t, report, []string{"PASS", "PASS"}, "")
				_, err = c.ReportExecution(ctx, report)
				must(t, err)
				_, err = c.ReportStopEvidence(ctx, safetyRequest(t, identity, safetyFact(report.Report)))
				must(t, err)
				must(t, s.settleControlledResource(ctx, job, env, resource))
				var held bool
				must(t, db.QueryRowContext(ctx, "SELECT environment_run_id IS NOT NULL FROM environment_resources WHERE id=?", resource).Scan(&held))
				if held != (ordinal == 1) {
					t.Fatal(held, ordinal)
				}
			}
		}
		wait(t, ctx, 6*time.Second, func() bool {
			must(t, aggregation.FinalizeJob(ctx, db, job))
			var state string
			must(t, db.QueryRowContext(ctx, "SELECT status FROM jobs WHERE id=?", job).Scan(&state))
			switch mode {
			case "gap-stop", "bound-stop":
				return state == "CANCELLED"
			case "infra":
				return state == "FAILED"
			default:
				return state == "COMPLETED"
			}
		})
		progress, err := aggregation.New(db).Progress(ctx, job)
		must(t, err)
		if !progress.ExecutionSettled {
			t.Fatal(progress)
		}
		var attempts int
		must(t, db.QueryRowContext(ctx, `SELECT COUNT(*) FROM execution_attempts a JOIN execution_units u ON u.id=a.execution_unit_id WHERE u.job_id=?`, job).Scan(&attempts))
		want := 1
		if mode == "bound-stop" {
			want = 2
		}
		if mode == "continue" {
			want = 3
		}
		if attempts != want || (mode != "continue" && progress.CasesNotRun != 4) || (mode == "infra" && progress.CasesIncomplete != 1) {
			t.Fatal(attempts, progress)
		}
		forms = append(forms, map[string]any{"mode": mode, "attempts": attempts, "progress": progress})
	}
	g := generation.New(db)
	p := makeSequencePlan(2, 2, "t11-gap")
	job, err := g.Accept(ctx, "wp3-t11", "gap", p)
	must(t, err)
	must(t, g.Initialize(ctx, job, p, 3))
	first, err := g.Claim(ctx, job, "wp3-t11", time.Minute)
	must(t, err)
	must(t, g.Generate(ctx, first))
	required, err := g.Claim(ctx, job, "wp3-t11", time.Minute)
	must(t, err)
	env := envID(t, ctx, db, job)
	rid, err := sch.RegisterResource(ctx, "t11-gap", controlledResource, "t11-gap", identity.ExecutorId)
	must(t, err)
	must(t, sch.SetHealth(ctx, rid, "HEALTHY"))
	r, k := boundResource(t, ctx, db, c, identity, job, env, rid, seq+1)
	_, err = c.AccessResource(ctx, k)
	must(t, err)
	r = caseReport(t, r, []string{"PASS", "PASS"}, "")
	_, err = c.ReportExecution(ctx, r)
	must(t, err)
	_, err = c.ReportStopEvidence(ctx, safetyRequest(t, identity, safetyFact(r.Report)))
	must(t, err)
	must(t, s.settleControlledResource(ctx, job, env, rid))
	_, err = g.FailPermanently(ctx, job, "gap-failure", "remaining required batch failed", &required)
	must(t, err)
	must(t, s.settleControlledResource(ctx, job, env, rid))
	wait(t, ctx, 5*time.Second, func() bool {
		must(t, aggregation.FinalizeJob(ctx, db, job))
		var state string
		must(t, db.QueryRowContext(ctx, "SELECT status FROM jobs WHERE id=?", job).Scan(&state))
		return state == "FAILED"
	})
	progress, err := aggregation.New(db).Progress(ctx, job)
	must(t, err)
	if !progress.ExecutionSettled || progress.CasesNotRun != 4 || progress.Generated != 3 {
		t.Fatal(progress)
	}
	forms = append(forms, map[string]any{"mode": "t11-gap", "attempts": 1, "progress": progress})
	evidence(t, dir, "sequence-matrix", forms)
}
