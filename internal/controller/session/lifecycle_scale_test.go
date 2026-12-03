package session

import (
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/controller/generation"
	"github.com/gemhr/TaskMesh/internal/controller/jobstop"
	"github.com/gemhr/TaskMesh/internal/controller/outbox"
	"github.com/gemhr/TaskMesh/internal/platform/result"
	"google.golang.org/grpc/codes"
)

func TestLifecycle105000Sweep(t *testing.T) {
	ctx, db, dir := real(t)
	controller := startStopController(t, ctx, dir, "scale-controller-first")
	stable := client(t, serveFixture(t, ctx, New(db)))
	reg := request("wp3-sweep", 1)
	s, err := stable.RegisterExecutor(ctx, reg)
	must(t, err)
	keepWP3Lease(t, ctx, stable, reg, s)
	id := authIdentity(reg, s)
	c := client(t, os.Getenv("TASKMESH_GRPC_ADDR"))
	api := newStopHTTP(t)
	api.start(t, ctx, dir, "scale-stop-api", true)
	const each = 21000
	var jobs [5]int64
	prepAt := time.Now()
	for i := range 4 {
		jobs[i] = planCommands(t, ctx, db, reg.ExecutorId, fmt.Sprintf("wp3-sweep-%d", i), each)
	}
	g := generation.New(db)
	plan := generation.Plan{ExecutorID: reg.ExecutorId, Items: make([]string, each+1000)}
	for i := range plan.Items {
		plan.Items[i] = fmt.Sprintf("plan-%05d", i)
	}
	jobs[4], err = g.Accept(ctx, "wp3-sweep", "planner-partial", plan)
	must(t, err)
	must(t, g.Initialize(ctx, jobs[4], plan, 1000))
	for range 21 {
		x, e := g.Claim(ctx, jobs[4], "capacity-planner", time.Minute)
		must(t, e)
		must(t, g.Generate(ctx, x))
	}
	required, err := g.Claim(ctx, jobs[4], "capacity-planner", time.Minute)
	must(t, err)
	never := seedWP3Attempts(t, ctx, db, id, jobs[1], 32, false)
	live := seedWP3Attempts(t, ctx, db, id, jobs[2], 1, false)
	osReports := seedWP3Attempts(t, ctx, db, id, jobs[3], 32, true)
	plannerProof := seedWP3Attempts(t, ctx, db, id, jobs[4], 1, false)
	claims, _, err := outbox.New(db).ClaimBatch(ctx, "pending-check", 1, 6*time.Second)
	must(t, err)
	if len(claims) != 1 || claims[0].ManifestID != jobs[0] {
		t.Fatal(claims)
	}
	r := wireReceipt(id, claims[0], 910000000)
	d, err := c.RecordReceipt(ctx, r)
	must(t, err)
	if d.GetKind() != pb.ReceiptDecision_REGISTERED {
		t.Fatal(d)
	}
	setup := time.Since(prepAt).Milliseconds()

	var facts [5]jobstop.Fact
	begun := time.Now()
	admission := map[int64]int64{}
	for i := range 4 {
		at := time.Now()
		facts[i] = api.require(t, ctx, jobs[i], api.write, fmt.Sprintf("stop%d", i), "capacity stop", 202)
		admission[jobs[i]] = time.Since(at).Microseconds()
	}
	at := time.Now()
	facts[4], err = g.FailPermanently(ctx, jobs[4], "required-failed", "permanent generation failure", &required)
	must(t, err)
	admission[jobs[4]] = time.Since(at).Microseconds()
	stopsMS := time.Since(begun).Milliseconds()
	_, err = c.AuthorizeStart(ctx, &pb.AuthorizeStartRequest{Receipt: r, RequestId: fmt.Sprintf("%032x", claims[0].AttemptID)})
	expectControl(t, err, codes.FailedPrecondition)
	if _, err = g.Claim(ctx, jobs[4], "too-late", time.Minute); !errors.Is(err, generation.ErrStopped) {
		t.Fatal(err)
	}
	page, err := c.GetExecutionControl(ctx, &pb.ExecutionControlRequest{Session: id, BoundedScan: true, Limit: 100, PriorityAttemptIds: []int64{live[0].Report.AttemptId}})
	must(t, err)
	if len(page.PriorityIntents) != 1 || page.PriorityIntents[0].JobId != jobs[2] {
		t.Fatal(page)
	}
	propagationMS := time.Since(begun).Milliseconds()
	var savedCursor int64
	priorCursor := int64(-2)
	wait(t, ctx, 12*time.Second, func() bool {
		must(t, db.QueryRowContext(ctx, "SELECT sweep_after FROM job_stops WHERE job_id=?", jobs[1]).Scan(&savedCursor))
		if savedCursor != priorCursor {
			t.Logf("job=%d observed cursor=%d after=%s", jobs[1], savedCursor, time.Since(begun))
			priorCursor = savedCursor
		}
		return savedCursor >= 512 && savedCursor < each-1
	})
	controller.kill(t)
	var unchanged int64
	must(t, db.QueryRowContext(ctx, "SELECT sweep_after FROM job_stops WHERE job_id=?", jobs[1]).Scan(&unchanged))
	if unchanged < savedCursor || unchanged >= each-1 {
		t.Fatal(savedCursor, unchanged)
	}
	startStopController(t, ctx, dir, "scale-controller-resumed")
	c = client(t, os.Getenv("TASKMESH_GRPC_ADDR"))
	settle := func(reports []*pb.ReportExecutionRequest, f *jobstop.Fact) {
		t.Helper()
		for _, r := range reports {
			e := safetyFact(r.Report)
			if f != nil {
				e.Kind, e.Scope, e.Observation, e.Stop = result.NeverStarted, "LOCAL_LAUNCH_GATE", nil, &result.SafetyStop{RequestID: f.RequestID, Source: f.Source, Version: f.Version}
			}
			ack, e1 := c.ReportStopEvidence(ctx, safetyRequest(t, id, e))
			must(t, e1)
			if ack.Decision != result.Safe {
				t.Fatal(ack)
			}
		}
	}
	beginT10 := time.Now()
	settle(never, &facts[1])
	settle(osReports, nil)
	settle(plannerProof, &facts[4])
	t10MS := time.Since(beginT10).Milliseconds()
	type snapshot struct {
		Job                                                               int64
		Status, Source                                                    string
		Plan, Units, Disposed, Pending, Grants, Safety, Reports, Mismatch int
		Cursor                                                            int64
		Done                                                              bool
	}
	var audit []snapshot
	var converged, swept [5]int64
	wait(t, ctx, 65*time.Second, func() bool {
		all := true
		for i, job := range jobs {
			var state string
			var done bool
			must(t, db.QueryRowContext(ctx, "SELECT j.status,s.sweep_done FROM jobs j JOIN job_stops s ON s.job_id=j.id WHERE j.id=?", job).Scan(&state, &done))
			want := "CANCELLED"
			if i == 2 {
				want = "CANCELLING"
			}
			if i == 4 {
				want = "FAILED"
			}
			if done && swept[i] == 0 {
				swept[i] = time.Since(begun).Milliseconds()
			}
			if state != want || !done {
				all = false
				continue
			}
			if converged[i] == 0 {
				converged[i] = time.Since(begun).Milliseconds()
			}
		}
		return all
	})
	for i, job := range jobs {
		x := snapshot{Job: job}
		must(t, db.QueryRowContext(ctx, `SELECT j.status,s.source,s.sweep_after,s.sweep_done,m.item_count
 FROM jobs j JOIN job_stops s ON s.job_id=j.id JOIN manifests m ON m.job_id=j.id WHERE j.id=?`, job).
			Scan(&x.Status, &x.Source, &x.Cursor, &x.Done, &x.Plan))
		for first := 0; first < each+1000; first += 1000 {
			var n snapshot
			must(t, db.QueryRowContext(ctx, `SELECT COUNT(*),COALESCE(SUM(u.status IN ('COMPLETED','FAILED','CANCELLED','SKIPPED')),0),
 COALESCE(SUM(COALESCE(o.status IN ('PENDING','CLAIMED'),0)),0),COUNT(g.attempt_id),COUNT(e.attempt_id),COUNT(r.attempt_id),
 COALESCE(SUM(a.id IS NULL OR o.message_id IS NULL OR o.message_id<>CONCAT('execute-',a.id) OR
 a.execution_unit_id<>u.id OR a.executor_id<>? OR a.executor_session_epoch<>? OR
 JSON_UNQUOTE(JSON_EXTRACT(o.envelope,'$.message_id'))<>o.message_id OR
 JSON_EXTRACT(o.envelope,'$.execution_unit_id')<>u.id OR JSON_EXTRACT(o.envelope,'$.attempt_id')<>a.id OR
 JSON_EXTRACT(o.envelope,'$.manifest_id')<>u.job_id OR JSON_EXTRACT(o.envelope,'$.plan_key')<>u.plan_key OR
 (g.attempt_id IS NOT NULL AND (rc.attempt_id IS NULL OR rc.volume_id<>? OR rc.body_digest<>UNHEX(SHA2(CAST(o.envelope AS CHAR),256)))) OR
 (e.attempt_id IS NOT NULL AND (e.launch_id<>g.launch_id OR e.decision<>'SAFE' OR e.digest<>UNHEX(SHA2(e.body,256)))) OR
 (r.attempt_id IS NOT NULL AND (r.launch_id<>g.launch_id OR r.result_digest<>UNHEX(SHA2(r.result_body,256)))) OR
 (g.attempt_id IS NULL AND (u.status NOT IN ('CANCELLED','SKIPPED') OR a.status<>'REVOKED'))),0)
 FROM execution_units u FORCE INDEX(job_id)
 LEFT JOIN execution_attempts a ON a.id=u.current_attempt_id
 LEFT JOIN outbox_events o FORCE INDEX(attempt_id) ON o.attempt_id=a.id AND o.command_kind='EXECUTE'
 LEFT JOIN execution_start_grants g ON g.attempt_id=a.id
 LEFT JOIN execution_receipts rc ON rc.message_id=o.message_id AND rc.attempt_id=g.attempt_id
 LEFT JOIN execution_safety_evidence e ON e.attempt_id=a.id
 LEFT JOIN execution_reports r ON r.attempt_id=a.id AND r.report_seq=1
 WHERE u.job_id=? AND u.plan_key>=? AND u.plan_key<?`, id.ExecutorId, id.SessionEpoch, id.VolumeId, job, first, first+1000).
				Scan(&n.Units, &n.Disposed, &n.Pending, &n.Grants, &n.Safety, &n.Reports, &n.Mismatch))
			if first < each && n.Units != 1000 || first >= each && n.Units != 0 {
				t.Fatal(job, first, n)
			}
			x.Units += n.Units
			x.Disposed += n.Disposed
			x.Pending += n.Pending
			x.Grants += n.Grants
			x.Safety += n.Safety
			x.Reports += n.Reports
			x.Mismatch += n.Mismatch
		}
		if x.Units != each || x.Mismatch != 0 || x.Pending != 0 || x.Disposed != each && (i != 2 || x.Disposed != each-1) {
			t.Fatal(x)
		}
		if x.Grants != []int{0, 32, 1, 32, 1}[i] || x.Safety != []int{0, 32, 0, 32, 1}[i] || x.Reports != []int{0, 0, 0, 32, 0}[i] {
			t.Fatal(x)
		}
		if i == 4 {
			var failed, done int
			must(t, db.QueryRowContext(ctx, "SELECT SUM(status='FAILED'),SUM(status='DONE') FROM job_batches WHERE job_id=?", job).Scan(&failed, &done))
			if failed != 1 || done != 21 || x.Plan-x.Units != 1000 {
				t.Fatal(failed, done, x)
			}
		}
		audit = append(audit, x)
	}
	// 使用正式大 Job 的真实数据，区分受理主键锁和终态判定的扫描范围。
	access := map[string]any{}
	for key, query := range map[string]string{
		"stop_job_lock":  "EXPLAIN FORMAT=JSON SELECT status,stop_reason FROM jobs WHERE id=? FOR UPDATE",
		"finalize_units": "EXPLAIN FORMAT=JSON SELECT COUNT(*),COALESCE(SUM(status IN ('FAILED','CANCELLED')),0) FROM execution_units WHERE job_id=?",
		"finalize_history": `EXPLAIN FORMAT=JSON SELECT EXISTS(SELECT 1 FROM execution_units u JOIN execution_attempts a ON a.execution_unit_id=u.id
 LEFT JOIN execution_start_grants g ON g.attempt_id=a.id LEFT JOIN execution_safety_evidence e ON e.attempt_id=a.id
 WHERE u.job_id=? AND ((g.attempt_id IS NOT NULL AND COALESCE(e.decision,'')<>'SAFE') OR (g.attempt_id IS NULL AND a.status<>'REVOKED')))`,
	} {
		var planText string
		must(t, db.QueryRowContext(ctx, query, jobs[0]).Scan(&planText))
		access[key] = planText
	}
	evidence(t, dir, "wp4-lifecycle-access-plans", access)
	evidence(t, dir, "lifecycle-sweep-105000", map[string]any{"generated_units": 105000, "unproduced_plan": 1000, "fixture_grants": 66,
		"prepare_ms": setup, "complete_admission_ms": stopsMS, "admission_us": admission, "first_priority_propagation_ms": propagationMS,
		"controller_kill_cursor": unchanged, "t10_ms_after_restart": t10MS, "job_observed_sweep_ms": swept,
		"job_observed_settlement_ms": converged, "full_sql_audit": audit,
		"unauthorized_fence_verified": true, "real_linux_started": 0, "authorized_blocked_job": jobs[2]})
}
