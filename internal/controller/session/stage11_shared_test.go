package session

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"testing"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/controller/aggregation"
	"github.com/gemhr/TaskMesh/internal/controller/generation"
	"github.com/gemhr/TaskMesh/internal/controller/history"
	"github.com/gemhr/TaskMesh/internal/controller/jobstop"
	"github.com/gemhr/TaskMesh/internal/controller/outbox"
	"github.com/gemhr/TaskMesh/internal/controller/scheduler"
	"github.com/gemhr/TaskMesh/internal/platform/broker"
)

func postShared(t *testing.T, ctx context.Context, key, token string, envs []generation.EnvironmentPlan) (int, int64) {
	t.Helper()
	body, err := json.Marshal(map[string]any{"environments": envs})
	must(t, err)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+os.Getenv("TASKMESH_HTTP_ADDR")+"/v1/shared-jobs", bytes.NewReader(body))
	must(t, err)
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Idempotency-Key", key)
	res, err := http.DefaultClient.Do(req)
	must(t, err)
	defer res.Body.Close()
	var ack struct {
		Job int64 `json:"job_id"`
	}
	if res.StatusCode == http.StatusAccepted {
		must(t, json.NewDecoder(res.Body).Decode(&ack))
	}
	return res.StatusCode, ack.Job
}

func TestSharedSchedulingMySQL(t *testing.T) {
	ctx, db, dir := real(t)
	if os.Getenv("TASKMESH_SHARED_SUBMIT_TOKEN") == "" {
		t.Skip("需要共享调度夹具")
	}
	api := spawn(t, ctx, dir, "shared-api", "api", "TASKMESH_METRICS_ADDR="+os.Getenv("TASKMESH_STAGE11_API_METRICS"))
	api.ready(t, ctx, `"msg":"service_started"`)
	fixture := New(db)
	c := client(t, serveFixture(t, ctx, fixture))
	reg := request("shared-executor", 1)
	ss, err := c.RegisterExecutor(ctx, reg)
	must(t, err)
	keepWP3Lease(t, ctx, c, reg, ss)
	id := authIdentity(reg, ss)
	conn, err := broker.Dial(ctx, 3*time.Second)
	must(t, err)
	defer conn.Close()
	ch, err := conn.Channel()
	must(t, err)
	_, err = broker.Declare(ch, reg.ExecutorId)
	must(t, err)
	must(t, ch.Close())
	s := scheduler.New(db)
	resource := func(key, cap string, healthy bool) int64 {
		t.Helper()
		r, err := s.RegisterResource(ctx, key, controlledResource, cap, reg.ExecutorId)
		must(t, err)
		if healthy {
			must(t, s.SetHealth(ctx, r, "HEALTHY"))
		}
		return r
	}
	r1 := resource("hot", "shared", true)
	r2 := resource("healthy", "shared", true)
	r3 := resource("other", "different", true)
	r4 := resource("out-of-list", "shared", true)
	r5 := resource("quarantine", "shared", true)
	r6 := resource("ci-handoff", "shared", true)
	token := os.Getenv("TASKMESH_SHARED_SUBMIT_TOKEN")
	plan := func(priority string, ids ...int64) []generation.EnvironmentPlan {
		return []generation.EnvironmentPlan{{ResourceType: controlledResource, Capability: "shared", Source: "MANUAL", Priority: priority, ResourceIDs: ids, Versions: []string{"v1"}, Cases: []string{"case"}}}
	}
	submit := func(key string, p []generation.EnvironmentPlan) int64 {
		t.Helper()
		code, job := postShared(t, ctx, key, token, p)
		if code != 202 || job == 0 {
			t.Fatal(code, job, key)
		}
		return job
	}
	if code, _ := postShared(t, ctx, "anonymous", "invalid", plan("HIGH", r1)); code != 401 {
		t.Fatal(code)
	}
	if code, _ := postShared(t, ctx, "bad", token, plan("URGENT", r1)); code != 400 {
		t.Fatal(code)
	}
	if code, _ := postShared(t, ctx, "duplicates", token, plan("HIGH", r1, r1)); code != 400 {
		t.Fatal(code)
	}
	hold := makeSequencePlan(1, 1, "shared")
	hold.Environments[0].ResourceIDs = []int64{r5}
	holder := generateSequence(t, ctx, db, "quarantined-owner", hold)
	held, err := s.Allocate(ctx, scheduler.Candidate{Job: holder, Environment: envID(t, ctx, db, holder), Resource: r5, Executor: id.ExecutorId, Epoch: id.SessionEpoch})
	must(t, err)
	_, err = db.ExecContext(ctx, "UPDATE environment_resources SET state='QUARANTINED' WHERE id=?", r5)
	must(t, err)
	ciPlan := makeSequencePlan(1, 1, "shared")
	ciPlan.Environments[0].ResourceIDs = []int64{r6}
	ci := generateSequence(t, ctx, db, "running-three-version-ci", ciPlan)
	ciEnv := envID(t, ctx, db, ci)
	ciFirst, err := s.Allocate(ctx, scheduler.Candidate{Job: ci, Environment: ciEnv, Resource: r6, Executor: id.ExecutorId, Epoch: id.SessionEpoch})
	must(t, err)
	ciWaiting := submit("high-behind-ci", plan("HIGH", r6))
	blocked := submit("blocked", plan("HIGH", r5, r3))
	if _, err = s.Allocate(ctx, scheduler.Candidate{Job: blocked, Environment: envID(t, ctx, db, blocked), Resource: r4, Executor: id.ExecutorId, Epoch: id.SessionEpoch}); err != scheduler.ErrNoResource {
		t.Fatal("outside candidate predicate", err)
	}
	low := submit("low", plan("LOW", r1))
	normal := submit("normal", plan("", r1))
	normal2 := submit("normal2", plan("NORMAL", r1))
	high := submit("high", plan("HIGH", r1))
	mixed := submit("mixed", plan("NORMAL", r5, r1, r3, r2))
	if got := submit("high", plan("HIGH", r1)); got != high {
		t.Fatal(got, high)
	}
	if code, _ := postShared(t, ctx, "high", token, plan("LOW", r1)); code != 409 {
		t.Fatal(code)
	}
	cancelled := submit("cancel", plan("HIGH", r1))
	_, err = jobstop.New(db).Cancel(ctx, cancelled, "cancel-wait", "cancel waiting")
	must(t, err)
	p := spawn(t, ctx, dir, "shared-controller-a", "controller", "TASKMESH_METRICS_ADDR="+os.Getenv("TASKMESH_STAGE11_CONTROLLER_METRICS"))
	p.ready(t, ctx, `"msg":"service_started"`)
	q := spawn(t, ctx, dir, "shared-controller-b", "controller", "TASKMESH_GRPC_ADDR="+os.Getenv("TASKMESH_STAGE11_SECOND_GRPC"), "TASKMESH_METRICS_ADDR="+os.Getenv("TASKMESH_STAGE11_SECOND_METRICS"))
	q.ready(t, ctx, `"msg":"service_started"`)
	authority := client(t, os.Getenv("TASKMESH_GRPC_ADDR"))
	binding := func(job int64) scheduler.Binding {
		t.Helper()
		env := envID(t, ctx, db, job)
		var b scheduler.Binding
		wait(t, ctx, 8*time.Second, func() bool {
			b, err = s.Resolve(ctx, job, env)
			return err == nil
		})
		return b
	}
	var stats fleetSamples
	complete := func(job int64, b scheduler.Binding, seq int64) {
		t.Helper()
		claim := outbox.Claim{AttemptID: b.Attempt, UnitID: b.Unit, ExecutorEpoch: id.SessionEpoch, ManifestID: job}
		claim.MessageID = b.MessageID
		wait(t, ctx, 8*time.Second, func() bool {
			return db.QueryRowContext(ctx, "SELECT envelope FROM outbox_events WHERE message_id=? AND status='PUBLISHED'", b.MessageID).Scan(&claim.Envelope) == nil
		})
		var report *pb.ReportExecutionRequest
		must(t, mixedTry(ctx, &stats, func(call context.Context) error {
			var err error
			report, err = prepareReport(call, authority, id, claim, seq)
			return err
		}))
		_, err := authority.AccessResource(ctx, &pb.ResourceAccessRequest{Session: id, JobId: job, ExecutionUnitId: b.Unit, AttemptId: b.Attempt, ResourceId: b.Resource, ResourceFencingToken: b.Token, LaunchId: report.Report.LaunchId})
		must(t, err)
		report = caseReport(t, report, []string{"PASS"}, "")
		_, err = authority.ReportExecution(ctx, report)
		must(t, err)
		_, err = authority.ReportStopEvidence(ctx, safetyRequest(t, id, safetyFact(report.Report)))
		must(t, err)
	}
	bHigh := binding(high)
	bMixed := binding(mixed)
	if bHigh.Resource != r1 || bMixed.Resource != r2 {
		t.Fatal(bHigh, bMixed)
	}
	var last string
	wait(t, ctx, 8*time.Second, func() bool {
		return db.QueryRowContext(ctx, "SELECT last_schedule_outcome FROM environment_runs WHERE job_id=?", blocked).Scan(&last) == nil && last == "NO_RESOURCE"
	})
	var firstWait string
	must(t, db.QueryRowContext(ctx, "SELECT CAST(resource_wait_started_at AS CHAR) FROM environment_runs WHERE job_id=?", low).Scan(&firstWait))
	p.kill(t)
	p = spawn(t, ctx, dir, "shared-controller-restarted", "controller", "TASKMESH_METRICS_ADDR="+os.Getenv("TASKMESH_STAGE11_CONTROLLER_METRICS"))
	p.ready(t, ctx, `"msg":"service_started"`)
	authority = client(t, os.Getenv("TASKMESH_GRPC_ADDR"))
	complete(high, bHigh, 2)
	complete(mixed, bMixed, 3)
	order := []int64{high}
	pending := map[int64]bool{normal: true, normal2: true, low: true}
	for i := range 3 {
		var job int64
		wantToken := int64(i + 2)
		wait(t, ctx, 8*time.Second, func() bool {
			return db.QueryRowContext(ctx, `SELECT e.job_id FROM resource_leases l JOIN environment_runs e ON e.id=l.environment_run_id WHERE l.resource_id=? AND l.fencing_token=?`, r1, wantToken).Scan(&job) == nil
		})
		b := binding(job)
		if !pending[job] || b.Resource != r1 || b.Token != wantToken {
			t.Fatal(job, b, pending)
		}
		delete(pending, job)
		complete(job, b, int64(4+i))
		order = append(order, job)
	}
	var beforeCIBeforeRelease, versions int
	for ordinal := range 3 {
		b := ciFirst
		if ordinal > 0 {
			wait(t, ctx, 8*time.Second, func() bool {
				return db.QueryRowContext(ctx, `SELECT u.id,a.id,a.resource_id,a.resource_fencing_token,o.message_id
 FROM execution_units u JOIN execution_attempts a ON a.id=u.current_attempt_id JOIN outbox_events o ON o.attempt_id=a.id
 WHERE u.environment_run_id=? AND u.version_ordinal=? AND o.command_kind='EXECUTE'`, ciEnv, ordinal).Scan(&b.Unit, &b.Attempt, &b.Resource, &b.Token, &b.MessageID) == nil
			})
		}
		must(t, db.QueryRowContext(ctx, `SELECT COUNT(*) FROM execution_attempts a JOIN execution_units u ON u.id=a.execution_unit_id WHERE u.job_id=?`, ciWaiting).Scan(&beforeCIBeforeRelease))
		if beforeCIBeforeRelease != 0 || b.Resource != r6 || b.Token != ciFirst.Token {
			t.Fatal("manual taken during CI or HANDOFF", b, ordinal)
		}
		complete(ci, b, int64(20+ordinal))
		versions++
	}
	bAfterCI := binding(ciWaiting)
	if bAfterCI.Resource != r6 || bAfterCI.Token != ciFirst.Token+1 {
		t.Fatal(bAfterCI)
	}
	complete(ciWaiting, bAfterCI, 30)
	var unchanged string
	var bad, stillHeld, connectionLimit int
	must(t, db.QueryRowContext(ctx, "SELECT CAST(resource_wait_started_at AS CHAR) FROM environment_runs WHERE job_id=?", low).Scan(&unchanged))
	must(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM execution_attempts a JOIN execution_units u ON u.id=a.execution_unit_id WHERE u.job_id IN (?,?)", blocked, cancelled).Scan(&bad))
	must(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM environment_resources WHERE id=? AND state='QUARANTINED' AND environment_run_id=(SELECT environment_run_id FROM execution_units WHERE id=?)", r5, held.Unit).Scan(&stillHeld))
	must(t, db.QueryRowContext(ctx, "SELECT @@max_connections").Scan(&connectionLimit))
	if bad != 0 || stillHeld != 1 || unchanged != firstWait {
		t.Fatal(bad, stillHeld, unchanged, firstWait)
	}
	ops := func(path string) json.RawMessage {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+os.Getenv("TASKMESH_HTTP_ADDR")+"/v1/ops/"+path, nil)
		must(t, err)
		req.Header.Set("Authorization", "Bearer "+os.Getenv("TASKMESH_OPS_READ_TOKEN"))
		res, err := http.DefaultClient.Do(req)
		must(t, err)
		defer res.Body.Close()
		var body json.RawMessage
		if res.StatusCode != 200 {
			t.Fatal("operations", path, res.StatusCode)
		}
		must(t, json.NewDecoder(res.Body).Decode(&body))
		return body
	}
	evidence(t, dir, "ops-waiting", ops("scheduler-waiting?limit=2"))
	diagnostic := ops(fmt.Sprintf("environments?id=%d", blocked))
	if !bytes.Contains(diagnostic, []byte("QUARANTINED")) || !bytes.Contains(diagnostic, []byte("NO_RESOURCE")) {
		t.Fatal(string(diagnostic))
	}
	evidence(t, dir, "ops-blocked", diagnostic)
	if os.Getenv("TASKMESH_CASE_HISTORY_ARCHIVE") == "1" {
		wait(t, ctx, 8*time.Second, func() bool {
			var status string
			return db.QueryRowContext(ctx, "SELECT status FROM jobs WHERE id=?", high).Scan(&status) == nil && status == "COMPLETED"
		})
		wanted := aggregation.New(db)
		a := history.NewArchiver(db)
		var archived bool
		wait(t, ctx, 8*time.Second, func() bool {
			_, err := a.MoveBefore(ctx, time.Now().UTC().Add(time.Hour))
			must(t, err)
			page, err := wanted.CaseHistory(ctx, high, bHigh.Unit, bHigh.Attempt, -1, 20)
			must(t, err)
			if len(page.Items) != 1 || page.Items[0].Outcome != "PASS" {
				t.Fatal(page)
			}
			archived = page.Items[0].Archived
			return archived
		})
		evidence(t, dir, "shared-archive-coexist", map[string]any{"archived": archived, "original_scope": r1, "blocked_scope": r5})
	}
	var planSQL string
	must(t, db.QueryRowContext(ctx, `EXPLAIN FORMAT=JSON SELECT id FROM environment_runs FORCE INDEX(environment_priority_due)
 WHERE status='PLANNED' AND base_priority=2 AND next_schedule_at<=UTC_TIMESTAMP(6) ORDER BY next_schedule_at,id LIMIT 16`).Scan(&planSQL))
	evidence(t, dir, "shared", map[string]any{"formal_http_status": 202, "hot_resource_allocation_order": order, "blocked_job": blocked, "cancelled_job": cancelled,
		"resources": []int64{r1, r2, r5}, "controller_pids": []int{p.cmd.Process.Pid, q.cmd.Process.Pid}, "max_connections": connectionLimit,
		"scope_rejected_outside_candidate": true, "wait_origin_preserved": true, "query_plan": json.RawMessage(planSQL), "broker_published": true, "ci_versions_before_high": versions, "ci_token": ciFirst.Token, "manual_after_ci_token": bAfterCI.Token})
}
