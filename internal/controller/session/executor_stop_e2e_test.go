package session

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/controller/aggregation"
	"github.com/gemhr/TaskMesh/internal/controller/generation"
	"github.com/gemhr/TaskMesh/internal/controller/jobstop"
	"github.com/gemhr/TaskMesh/internal/controller/outbox"
	"github.com/gemhr/TaskMesh/internal/platform/broker"
	"github.com/gemhr/TaskMesh/internal/platform/control"
	"github.com/gemhr/TaskMesh/internal/platform/journal"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type heldStopGrant struct {
	*Service
	attempt            atomic.Int64
	once               sync.Once
	committed          chan string
	release            chan struct{}
	faultAttempt       atomic.Int64
	withheld, replayed atomic.Int64
}

func (h *heldStopGrant) AuthorizeStart(ctx context.Context, r *pb.AuthorizeStartRequest) (*pb.StartGrant, error) {
	v, err := h.Service.AuthorizeStart(ctx, r)
	if err != nil || r.GetReceipt().GetAttemptId() != h.attempt.Load() {
		return v, err
	}
	h.once.Do(func() { h.committed <- v.LaunchId })
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-h.release:
		return v, nil
	}
}

func (h *heldStopGrant) ReportStopEvidence(ctx context.Context, r *pb.StopEvidenceRequest) (*pb.StopEvidenceReceipt, error) {
	ack, err := h.Service.ReportStopEvidence(ctx, r)
	if err == nil && ack.AttemptId == h.faultAttempt.Load() {
		if !ack.Replayed && h.withheld.CompareAndSwap(0, 1) {
			return nil, status.Error(codes.Unavailable, "fixture suppressed committed T10 reply")
		}
		if ack.Replayed {
			h.replayed.Add(1)
		}
	}
	return ack, err
}

func TestExecutorStopRealLinux(t *testing.T) {
	if os.Getenv("TASKMESH_WP2_LINUX") != "1" {
		t.Skip("requires isolated Linux executors")
	}
	_, db, dir := real(t)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	_, port, err := net.SplitHostPort(os.Getenv("TASKMESH_GRPC_ADDR"))
	must(t, err)
	hold := &heldStopGrant{Service: New(db), committed: make(chan string, 1), release: make(chan struct{})}
	serve := make(chan string, 1)
	serverErr := make(chan error, 1)
	go func() {
		serverErr <- control.Serve(ctx, "0.0.0.0:"+port, 2*time.Second, func(s string) { serve <- s }, func(s *grpc.Server) { pb.RegisterExecutorControlServer(s, hold) })
	}()
	select {
	case <-serve:
	case e := <-serverErr:
		t.Fatal(e)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	go jobstop.New(db).RunSweep(ctx, slog.New(slog.NewTextHandler(io.Discard, nil)))
	wp3 := os.Getenv("TASKMESH_WP3_T10") == "1"
	if wp3 {
		go aggregation.RunLifecycle(ctx, db, slog.New(slog.NewTextHandler(io.Discard, nil)))
	}
	h := newStopHTTP(t)
	h.start(t, ctx, dir, "wp2-stop-api", true)

	idA, idB := "wp2-stop-a", "wp2-stop-b"
	planA := generation.Plan{ExecutorID: idA, Items: []string{"pass", "fail", "hold", "term", "ignore", "term", "ignore", "term", "ignore", "term", "ignore", "term", "ignore", "late"}}
	planB := generation.Plan{ExecutorID: idB, Items: []string{"slow", "slow", "slow", "slow", "slow", "timeout", "slow", "slow", "slow", "slow", "slow", "slow"}}
	orphan := generation.Plan{ExecutorID: idA, Items: []string{"orphan"}}
	plannerPlan := generation.Plan{ExecutorID: idB, Items: append([]string(nil), planB.Items...)}
	plannerPlan.Items[0] = "term"
	type asset struct {
		Executable     string
		Args           []string
		TimeoutSeconds int
	}
	assets := map[string]map[int]asset{}
	for _, plan := range []generation.Plan{planA, planB, orphan, plannerPlan} {
		body, e := json.Marshal(plan)
		must(t, e)
		key := fmt.Sprintf("%x", sha256.Sum256(body))
		assets[key] = map[int]asset{}
		for i, item := range plan.Items {
			limit := 30
			if item == "timeout" {
				limit = 1
			}
			assets[key][i] = asset{"wp2-asset.sh", []string{item}, limit}
		}
	}
	evidence(t, dir, "wp2-assets", assets)
	script := "#!/bin/sh\nset -eu\nprintf '%s\\n' \"$TASKMESH_LAUNCH_ID\" >> effect.txt\n" +
		"case \"$1\" in\npass) exit 0;;\nfail) exit 7;;\nslow) sleep 1;;\n" +
		"term) trap 'echo TERM >> signals.txt; exit 0' TERM; sleep 70 & echo $! > child.pid; wait;;\n" +
		"ignore) trap '' TERM; sleep 70 & echo $! > child.pid; wait;;\n" +
		"orphan) trap 'kill -STOP \"$PPID\"; echo TERM >> signals.txt' TERM; (trap '' TERM; exec sleep 70) & echo $! > child.pid; while kill -0 \"$!\" 2>/dev/null; do wait || :; done;;\n" +
		"timeout) sleep 50 & echo $! > child.pid; wait;;\n*) exit 88;;\nesac\n"
	must(t, os.WriteFile(filepath.Join(dir, "wp2-asset.sh"), []byte(script), 0600))
	conn, err := broker.Dial(ctx, 4*time.Second)
	must(t, err)
	defer conn.CloseDeadline(time.Now().Add(time.Second))
	ch, err := conn.Channel()
	must(t, err)
	prefix := strings.TrimSuffix(os.Getenv("TASKMESH_SESSION_BROKER"), "-rabbitmq-1")
	names := map[string]string{}
	queues := map[string]string{}
	docker := func(args ...string) ([]byte, error) {
		return exec.CommandContext(ctx, "docker", args...).CombinedOutput()
	}
	runDocker := func(args ...string) []byte {
		t.Helper()
		b, e := docker(args...)
		if e != nil {
			t.Fatalf("docker %s: %v %s", args[0], e, b)
		}
		return b
	}
	sqlite := func(id, query string, args ...string) []byte {
		return runDocker(append([]string{"exec", names[id], "python", "-c",
			"import json,sqlite3,sys; c=sqlite3.connect('/evidence/'+sys.argv[1]+'.sqlite',timeout=3); print(json.dumps(c.execute(sys.argv[2],sys.argv[3:]).fetchall()))", id, query}, args...)...)
	}
	for i, id := range []string{idA, idB} {
		queues[id], err = broker.Declare(ch, id)
		must(t, err)
		name := prefix + "-" + id
		names[id] = name
		slots := []string{"4", "1"}[i]
		runDocker("run", "-d", "--init", "--name", name, "--network", prefix+"_default", "--mount", "type=bind,src="+dir+",dst=/evidence",
			"-e", "TASKMESH_CONTROLLER_TARGET=host.docker.internal:"+port, "-e", "TASKMESH_AMQP_ADDR=rabbitmq:5672",
			"-e", "TASKMESH_AMQP_USER="+os.Getenv("TASKMESH_AMQP_USER"), "-e", "TASKMESH_AMQP_PASSWORD="+os.Getenv("TASKMESH_AMQP_PASSWORD"),
			"-e", "TASKMESH_EXECUTOR_ID="+id, "-e", "TASKMESH_JOURNAL_PATH=/evidence/"+id+".sqlite",
			"-e", "TASKMESH_EXECUTION_ROOT=/evidence/work-"+id, "-e", "TASKMESH_EXECUTION_ASSETS=/tmp/wp2-assets.json", "-e", "TASKMESH_EXECUTION_SLOTS="+slots,
			"python:3.12.6-slim", "/bin/sh", "-ec",
			"cp /evidence/executor-linux /tmp/executor; cp /evidence/wp2-assets.json /evidence/wp2-asset.sh /tmp/; chmod +x /tmp/executor /tmp/wp2-asset.sh; /tmp/executor & echo $! > /evidence/$TASKMESH_EXECUTOR_ID.pid; wait $! || :; exec sleep infinity")
		t.Cleanup(func() {
			b, _ := exec.Command("docker", "logs", name).CombinedOutput()
			_ = os.WriteFile(filepath.Join(dir, id+".log"), b, 0600)
			_, _ = exec.Command("docker", "rm", "-f", name).CombinedOutput()
		})
		wait(t, ctx, 10*time.Second, func() bool {
			var n int
			return db.QueryRowContext(ctx, "SELECT COUNT(*) FROM executor_nodes WHERE id=?", id).Scan(&n) == nil && n == 1
		})
	}
	g := generation.New(db)
	newJob := func(key string, p generation.Plan, batch int) int64 {
		t.Helper()
		id, e := g.Accept(ctx, "stage8-wp2", key, p)
		must(t, e)
		must(t, g.Initialize(ctx, id, p, batch))
		return id
	}
	add := func(job int64, count int) {
		t.Helper()
		for range count {
			claim, e := g.Claim(ctx, job, "wp2-e2e", time.Minute)
			must(t, e)
			must(t, g.Generate(ctx, claim))
		}
	}
	pool, err := broker.NewPublishPool(ctx, broker.PoolConfig{Connections: 1, Channels: 1, Window: 16, GlobalWindow: 16, ConfirmTimeout: 5 * time.Second, IOTimeout: 5 * time.Second})
	must(t, err)
	defer pool.Close(ctx)
	dispatch := func(want int) {
		t.Helper()
		cfg := outbox.DefaultDispatchConfig("wp2-linux")
		cfg.StopWhenIdle = true
		d, e := outbox.NewDispatcher(outbox.New(db), pool, cfg)
		must(t, e)
		s, e := d.Run(ctx)
		must(t, e)
		if s.Published != want {
			t.Fatal(s)
		}
	}
	reportCount := func(job int64) int {
		var n int
		_ = db.QueryRowContext(ctx, "SELECT COUNT(*) FROM execution_reports r JOIN execution_attempts a ON a.id=r.attempt_id JOIN execution_units u ON u.id=a.execution_unit_id WHERE u.job_id=?", job).Scan(&n)
		return n
	}

	jobA := newJob("a", planA, 1)
	add(jobA, 2)
	var faultAttempt int64
	if wp3 {
		must(t, db.QueryRowContext(ctx, "SELECT current_attempt_id FROM execution_units WHERE job_id=? AND plan_key=0", jobA).Scan(&faultAttempt))
		hold.faultAttempt.Store(faultAttempt)
		sqlite(idA, fmt.Sprintf("CREATE TRIGGER wp3_reject_local_ack BEFORE INSERT ON journal_safety_reporting WHEN NEW.acknowledged_us IS NOT NULL AND NEW.seq=(SELECT seq FROM journal_receipts WHERE message_id='execute-%d') BEGIN SELECT RAISE(ABORT,'wp3 fixture local ack'); END", faultAttempt))
	}
	dispatch(2)
	wait(t, ctx, 12*time.Second, func() bool { return reportCount(jobA) == 2 })
	add(jobA, 1)
	var heldID int64
	must(t, db.QueryRowContext(ctx, "SELECT current_attempt_id FROM execution_units WHERE job_id=? AND plan_key=2", jobA).Scan(&heldID))
	hold.attempt.Store(heldID)
	dispatch(1)
	var heldLaunch string
	select {
	case heldLaunch = <-hold.committed:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	add(jobA, len(planA.Items)-3)
	var lateID string
	var lateBody []byte
	must(t, db.QueryRowContext(ctx, "SELECT o.message_id,o.envelope FROM outbox_events o JOIN execution_units u ON u.current_attempt_id=o.attempt_id WHERE u.job_id=? AND u.plan_key=?", jobA, len(planA.Items)-1).Scan(&lateID, &lateBody))
	// 留出一条真实持久信封作为迟到传输夹具，之后按原 MessageID 重放。
	_, err = db.ExecContext(ctx, "UPDATE outbox_events SET next_attempt_at='9999-12-31 23:59:59.999999' WHERE message_id=?", lateID)
	must(t, err)
	jobB := newJob("b", planB, len(planB.Items))
	add(jobB, 1)
	progress, err := g.CheckComplete(ctx, jobB)
	must(t, err)
	if progress != generation.Complete {
		t.Fatal(progress)
	}
	dispatch(len(planA.Items) - 4 + len(planB.Items))
	wait(t, ctx, 12*time.Second, func() bool {
		raw := sqlite(idA, "SELECT count(*) FROM journal_receipts WHERE state='RUNNING'")
		return strings.TrimSpace(string(raw)) == "[[3]]"
	})
	f := h.require(t, ctx, jobA, h.write, "wp2-linux-stop", "WP2 Linux cancellation", 202)
	t9CommitObserved := time.Now().UnixMicro()
	wait(t, ctx, 12*time.Second, func() bool {
		raw := sqlite(idA, "SELECT count(*) FROM journal_job_stops WHERE job_id=?", fmt.Sprint(jobA))
		return strings.TrimSpace(string(raw)) == "[[1]]"
	})
	close(hold.release)
	wait(t, ctx, 10*time.Second, func() bool { return reportCount(jobA) == 5 })
	replay, err := pool.Submit(ctx, broker.PublishRequest{MessageID: lateID, Exchange: broker.Exchange, RoutingKey: idA, Body: lateBody})
	must(t, err)
	if res := <-replay; res.Status != broker.Routed {
		t.Fatal(res)
	}
	wait(t, ctx, 10*time.Second, func() bool {
		raw := sqlite(idA, "SELECT state FROM journal_receipts WHERE message_id=?", lateID)
		return strings.TrimSpace(string(raw)) == "[[\"VOID\"]]"
	})
	wait(t, ctx, 22*time.Second, func() bool { return reportCount(jobB) == len(planB.Items) })
	type audit struct {
		EvidenceID                    string
		Fact                          journal.SafetyEvidence
		State, Reported, Outcome      string
		Effect                        int
		SealedUS, StopToObservationUS int64
		T10AcceptedUS, T10DecidedUS   int64
		RunnerTermMarkerUS            int64
	}
	if wp3 {
		wait(t, ctx, 6*time.Second, func() bool {
			var completed int
			return db.QueryRowContext(ctx, "SELECT count(*) FROM jobs WHERE (id=? AND status='CANCELLED') OR (id=? AND status='FAILED')", jobA, jobB).Scan(&completed) == nil && completed == 2
		})
	}
	var audits []audit
	for _, id := range []string{idA, idB} {
		wantDone := 5
		if id == idB {
			wantDone = len(planB.Items)
		}
		wait(t, ctx, 5*time.Second, func() bool {
			return strings.TrimSpace(string(sqlite(id, "SELECT count(*) FROM journal_receipts WHERE state='DONE'"))) == fmt.Sprintf("[[%d]]", wantDone)
		})
		raw := sqlite(id, "SELECT e.evidence_id,cast(e.body as text),hex(e.digest),e.state,j.state,coalesce(x.outcome,''),coalesce(s.sealed_us,0),j.message_id,coalesce(hex(x.result_digest),''),coalesce(hex(x.result),''),hex(j.body),hex(j.digest),coalesce(hex(r.report_digest),'') FROM journal_safety_evidence e JOIN journal_receipts j USING(seq) LEFT JOIN journal_execution x USING(seq) LEFT JOIN journal_reporting r USING(seq) LEFT JOIN journal_job_stops s ON s.job_id=json_extract(cast(j.body as text),'$.manifest_id') ORDER BY e.seq")
		var rows [][]any
		must(t, json.Unmarshal(raw, &rows))
		want := 6
		if id == idB {
			want = len(planB.Items)
		}
		if len(rows) != want {
			t.Fatalf("%s=%s", id, raw)
		}
		for _, row := range rows {
			body := []byte(row[1].(string))
			sum := sha256.Sum256(body)
			if !strings.EqualFold(fmt.Sprintf("%x", sum), row[2].(string)) {
				t.Fatal("evidence digest", row[0])
			}
			a := audit{EvidenceID: row[0].(string), State: row[3].(string), Reported: row[4].(string), Outcome: row[5].(string), SealedUS: int64(row[6].(float64))}
			must(t, json.Unmarshal(body, &a.Fact))
			e := a.Fact
			if a.State != "PENDING" || !e.GateClosed || e.ExecutorID != id {
				t.Fatal(a)
			}
			var launch, epochInstance, dbResult, volume, dbResultBody, dbEnvelope, dbReceiptDigest, dbReportDigest string
			var original int64
			must(t, db.QueryRowContext(ctx, "SELECT g.launch_id,a.executor_session_epoch,o.instance_id,r.volume_id,coalesce(HEX(t.result_digest),''),coalesce(HEX(t.result_body),''),HEX(CAST(o_evt.envelope AS CHAR)),HEX(r.body_digest),coalesce(HEX(t.digest),'') FROM execution_start_grants g JOIN execution_attempts a ON a.id=g.attempt_id JOIN executor_registrations o ON o.executor_id=a.executor_id AND o.session_epoch=a.executor_session_epoch JOIN execution_receipts r ON r.attempt_id=a.id JOIN outbox_events o_evt ON o_evt.message_id=r.message_id LEFT JOIN execution_reports t ON t.attempt_id=a.id WHERE a.id=?", e.AttemptID).
				Scan(&launch, &original, &epochInstance, &volume, &dbResult, &dbResultBody, &dbEnvelope, &dbReceiptDigest, &dbReportDigest))
			if !strings.EqualFold(dbEnvelope, row[10].(string)) || !strings.EqualFold(dbReceiptDigest, row[11].(string)) {
				t.Fatal("immutable envelope or digest differs", e.AttemptID)
			}
			if wp3 {
				var raw, sha, decision string
				must(t, db.QueryRowContext(ctx, `SELECT CAST(body AS CHAR),HEX(digest),decision,
 TIMESTAMPDIFF(MICROSECOND,'1970-01-01',accepted_at),COALESCE(TIMESTAMPDIFF(MICROSECOND,'1970-01-01',decided_at),0)
 FROM execution_safety_evidence WHERE evidence_id=?`, a.EvidenceID).Scan(&raw, &sha, &decision, &a.T10AcceptedUS, &a.T10DecidedUS))
				if raw != string(body) || !strings.EqualFold(sha, row[2].(string)) || decision != "SAFE" {
					t.Fatal(e.AttemptID, decision)
				}
			}
			if e.LaunchID != launch || e.OriginalEpoch != original || e.OriginalInstance != epochInstance || e.VolumeID != volume || e.JobID != map[string]int64{idA: jobA, idB: jobB}[id] {
				t.Fatal(a)
			}
			effect, walkErr := os.ReadFile(filepath.Join(dir, "work-"+id, e.VolumeID, launch, "effect.txt"))
			if e.Kind == "NEVER_STARTED" {
				if id != idA || e.AttemptID != heldID || launch != heldLaunch || a.Reported != "STOPPED_BEFORE_START" || dbResult != "" ||
					!os.IsNotExist(walkErr) || e.Stop == nil || e.Stop.RequestID != f.RequestID {
					t.Fatal(a, walkErr)
				}
			} else {
				must(t, walkErr)
				if string(effect) != launch+"\n" || a.Reported != "DONE" || !strings.EqualFold(dbResult, row[8].(string)) || dbResult == "" || !strings.EqualFold(dbResultBody, row[9].(string)) || !strings.EqualFold(dbReportDigest, row[12].(string)) ||
					e.Observation == nil || !e.Observation.GroupGone || !e.Observation.RootReaped {
					t.Fatal(a, dbResult)
				}
				a.Effect = 1
				if a.Outcome == "CANCELLED" {
					if e.Stop == nil || !e.Observation.TermSent {
						t.Fatal(a)
					}
					a.StopToObservationUS = e.Observation.ObservedUS - a.SealedUS
					marker, err := os.Stat(filepath.Join(dir, "work-"+id, e.VolumeID, launch, "signals.txt"))
					if err == nil {
						a.RunnerTermMarkerUS = marker.ModTime().UnixMicro()
					} else if !os.IsNotExist(err) {
						t.Fatal(err)
					}
				}
				// 独立 Linux 检查。证据以受管理组为界。
				runDocker("exec", names[id], "python", "-c", "import os,sys; p=int(sys.argv[1]); ok=False\ntry: os.killpg(p,0)\nexcept ProcessLookupError: ok=True\nassert ok,p", fmt.Sprint(e.Observation.PID))
			}
			audits = append(audits, a)
		}
		checkQueue(t, ctx, queues[id], 0, 0)
	}
	evidence(t, dir, "wp2-linux-audit", audits)
	var aGrants, bGrants int
	for _, check := range []struct {
		job int64
		n   *int
	}{{jobA, &aGrants}, {jobB, &bGrants}} {
		must(t, db.QueryRowContext(ctx, "SELECT count(*) FROM execution_start_grants g JOIN execution_attempts a ON a.id=g.attempt_id JOIN execution_units u ON u.id=a.execution_unit_id WHERE u.job_id=?", check.job).Scan(check.n))
	}
	if aGrants != 6 || bGrants != len(planB.Items) {
		t.Fatal(aGrants, bGrants)
	}
	effects, err := filepath.Glob(filepath.Join(dir, "work-"+idA, "*", "*", "effect.txt"))
	must(t, err)
	if len(effects) != 5 {
		t.Fatal(effects)
	}
	evidence(t, dir, "wp2-linux-t9", map[string]any{"job_a": f, "job_b": jobB, "a_grants": aGrants, "b_grants": bGrants, "a_starts": len(effects), "a_reports": 5, "b_reports": len(planB.Items), "late_message": lateID, "held_launch": heldLaunch, "real_publisher": true, "commit_observed_us": t9CommitObserved})

	var plannerJob int64
	if wp3 {
		c := newJob("planner-permanent", plannerPlan, 1)
		plannerJob = c
		add(c, 1)
		dispatch(1)
		wait(t, ctx, 8*time.Second, func() bool {
			var n int
			return db.QueryRowContext(ctx, "SELECT count(*) FROM execution_units u JOIN execution_start_grants g ON g.attempt_id=u.current_attempt_id WHERE u.job_id=?", c).Scan(&n) == nil && n == 1
		})
		var plannerLaunch, plannerVolume string
		must(t, db.QueryRowContext(ctx, `SELECT g.launch_id,r.volume_id FROM execution_units u
 JOIN execution_start_grants g ON g.attempt_id=u.current_attempt_id JOIN execution_receipts r ON r.attempt_id=g.attempt_id
 WHERE u.job_id=?`, c).Scan(&plannerLaunch, &plannerVolume))
		wait(t, ctx, 5*time.Second, func() bool {
			_, err := os.Stat(filepath.Join(dir, "work-"+idB, plannerVolume, plannerLaunch, "child.pid"))
			return err == nil
		})
		claim, err := g.Claim(ctx, c, "fixture-planner", time.Minute)
		must(t, err)
		f, err := g.FailPermanently(ctx, c, "linux-t11", "required batch failed", &claim)
		must(t, err)
		t11CommitObserved := time.Now().UnixMicro()
		wait(t, ctx, 8*time.Second, func() bool {
			var state string
			return db.QueryRowContext(ctx, "SELECT status FROM jobs WHERE id=?", c).Scan(&state) == nil && state == "FAILED"
		})
		var total, failed, aborted, proofs int
		must(t, db.QueryRowContext(ctx, "SELECT count(*),SUM(status='FAILED'),SUM(status='ABORTED') FROM job_batches WHERE job_id=?", c).Scan(&total, &failed, &aborted))
		must(t, db.QueryRowContext(ctx, "SELECT count(*) FROM execution_units u JOIN execution_safety_evidence e ON e.attempt_id=u.current_attempt_id WHERE u.job_id=?", c).Scan(&proofs))
		if total != len(planB.Items) || failed != 1 || aborted != total-2 || proofs != 1 {
			t.Fatal(total, failed, aborted, proofs)
		}
		var localPending string
		wait(t, ctx, 6*time.Second, func() bool {
			localPending = strings.TrimSpace(string(sqlite(idA, "SELECT j.state,coalesce(p.failures,0),p.acknowledged_us FROM journal_receipts j LEFT JOIN journal_safety_reporting p USING(seq) WHERE j.message_id=?", fmt.Sprintf("execute-%d", faultAttempt))))
			var result [][]any
			return json.Unmarshal([]byte(localPending), &result) == nil && len(result) == 1 && result[0][0] == "DONE" && result[0][1].(float64) > 0 && result[0][2] == nil && hold.withheld.Load() == 1
		})
		timing := sqlite(idB, `SELECT s.sealed_us,CAST(e.body AS TEXT) FROM journal_job_stops s JOIN journal_receipts j
 ON json_extract(j.body,'$.manifest_id')=s.job_id LEFT JOIN journal_safety_evidence e USING(seq)
 WHERE s.job_id=?`, fmt.Sprint(c))
		marker, err := os.Stat(filepath.Join(dir, "work-"+idB, plannerVolume, plannerLaunch, "signals.txt"))
		must(t, err)
		var accepted, decided int64
		must(t, db.QueryRowContext(ctx, `SELECT TIMESTAMPDIFF(MICROSECOND,'1970-01-01',e.accepted_at),
 TIMESTAMPDIFF(MICROSECOND,'1970-01-01',e.decided_at)
 FROM execution_units u JOIN execution_safety_evidence e ON e.attempt_id=u.current_attempt_id
 WHERE u.job_id=? AND e.decision='SAFE'`, c).Scan(&accepted, &decided))
		evidence(t, dir, "wp3-planner-and-ack-fault", map[string]any{"planner": f, "generated": 1, "missing_plan": total - 1,
			"runner_term_marker_us": marker.ModTime().UnixMicro(), "t10_accepted_us": accepted, "t10_decided_us": decided,
			"commit_observed_us": t11CommitObserved,
			"local_timing_rows":  json.RawMessage(timing),
			"failed_batches":     failed, "aborted_batches": aborted, "T10": proofs, "fault_attempt": faultAttempt, "local_before_sigkill": localPending,
			"commit_response_withheld": hold.withheld.Load(), "center_replays_before_sigkill": hold.replayed.Load()})
	}
	orphanJob := newJob("orphan", orphan, 1)
	add(orphanJob, 1)
	dispatch(1)
	var oldPID, oldEpoch int64
	var oldLaunch, oldVolume string
	wait(t, ctx, 8*time.Second, func() bool {
		return db.QueryRowContext(ctx, "SELECT g.launch_id,a.executor_session_epoch,r.volume_id FROM execution_units u JOIN execution_attempts a ON a.id=u.current_attempt_id JOIN execution_start_grants g ON g.attempt_id=a.id JOIN execution_receipts r ON r.attempt_id=a.id WHERE u.job_id=?", orphanJob).Scan(&oldLaunch, &oldEpoch, &oldVolume) == nil
	})
	path := filepath.Join(dir, "work-"+idA, oldVolume, oldLaunch, "child.pid")
	var child []byte
	wait(t, ctx, 8*time.Second, func() bool { child, _ = os.ReadFile(path); return len(child) > 0 })
	raw := sqlite(idA, "SELECT pid FROM journal_execution WHERE launch_id=? AND pid IS NOT NULL", oldLaunch)
	var pidRows [][]int64
	must(t, json.Unmarshal(raw, &pidRows))
	if len(pidRows) != 1 {
		t.Fatal(string(raw))
	}
	oldPID = pidRows[0][0]
	readPID := strings.TrimSpace(string(runDocker("exec", names[idA], "cat", "/evidence/"+idA+".pid")))
	orphanStop := h.require(t, ctx, orphanJob, h.write, "wp2-orphan-stop", "executor interrupted after TERM", 202)
	terminationMarker := filepath.Join(dir, "work-"+idA, oldVolume, oldLaunch, "signals.txt")
	wait(t, ctx, 8*time.Second, func() bool {
		signal, e := os.ReadFile(terminationMarker)
		return e == nil && strings.Contains(string(signal), "TERM")
	})
	beforeKill := runDocker("exec", names[idA], "python", "-c", "import os,sys; p=int(sys.argv[1]); state=open('/proc/%d/status'%p).read(); assert any(line.startswith('State:') and line.split()[1]=='T' for line in state.splitlines()),state; print(p,'T')", readPID)
	killedAt := time.Now()
	runDocker("exec", names[idA], "python", "-c", "import os,signal,sys; p=int(sys.argv[1]); assert os.readlink('/proc/'+str(p)+'/exe')=='/tmp/executor'; os.kill(p,signal.SIGKILL)", readPID)
	live := runDocker("exec", names[idA], "python", "-c", "import os,sys; p=int(sys.argv[1]); c=int(sys.argv[2]); assert os.getpgid(c)==p; print(p,c)", fmt.Sprint(oldPID), strings.TrimSpace(string(child)))
	wait(t, ctx, 17*time.Second, func() bool {
		var expired bool
		return db.QueryRowContext(ctx, "SELECT lease_until<=UTC_TIMESTAMP(6) FROM executor_nodes WHERE id=?", idA).Scan(&expired) == nil && expired
	})
	var nextSafetyRetryUS int64
	if wp3 {
		sqlite(idA, "DROP TRIGGER wp3_reject_local_ack")
		var next [][]int64
		must(t, json.Unmarshal(sqlite(idA, `SELECT p.next_us FROM journal_safety_reporting p
 JOIN journal_receipts j USING(seq) WHERE j.message_id=?`, fmt.Sprintf("execute-%d", faultAttempt)), &next))
		if len(next) != 1 || len(next[0]) != 1 {
			t.Fatal(next)
		}
		nextSafetyRetryUS = next[0][0]
	}
	runDocker("exec", "-d", names[idA], "/bin/sh", "-ec", "echo $$ > /evidence/$TASKMESH_EXECUTOR_ID.pid; exec /tmp/executor >> /evidence/wp2-stop-a-restart.log 2>&1")
	wait(t, ctx, 14*time.Second, func() bool {
		var next int64
		if db.QueryRowContext(ctx, "SELECT session_epoch FROM executor_nodes WHERE id=?", idA).Scan(&next) != nil || next != oldEpoch+1 {
			return false
		}
		out := sqlite(idA, "SELECT j.state,x.reconcile_view FROM journal_execution x JOIN journal_receipts j USING(seq) WHERE x.launch_id=?", oldLaunch)
		return strings.TrimSpace(string(out)) == "[[\"UNCERTAIN\", \"OBSERVE_ONLY\"]]"
	})
	if wp3 {
		// 前一进程的重试退避保存在 Journal，由换代后的进程沿用。
		retryBudget := max(12*time.Second, time.Until(time.UnixMicro(nextSafetyRetryUS))+5*time.Second)
		wait(t, ctx, retryBudget, func() bool {
			return strings.TrimSpace(string(sqlite(idA, "SELECT decision FROM journal_receipts j JOIN journal_safety_reporting p USING(seq) WHERE j.message_id=? AND p.acknowledged_us IS NOT NULL", fmt.Sprintf("execute-%d", faultAttempt)))) == "[[\"SAFE\"]]"
		})
		var state string
		must(t, db.QueryRowContext(ctx, "SELECT status FROM jobs WHERE id=?", orphanJob).Scan(&state))
		if state != "CANCELLING" || hold.replayed.Load() < 1 {
			t.Fatal(state, hold.replayed.Load())
		}
		evidence(t, dir, "wp3-t10-ack-takeover", map[string]any{"ack_after_epoch_change": true, "t10_response_suppressed": hold.withheld.Load(), "t10_replays": hold.replayed.Load(), "fault_attempt": faultAttempt, "orphan_job_state": state, "next_retry_us": nextSafetyRetryUS})
	}
	noEvidence := sqlite(idA, "SELECT count(*) FROM journal_safety_evidence WHERE json_extract(cast(body as text),'$.launch_id')=?", oldLaunch)
	if string(bytes.TrimSpace(noEvidence)) != "[[0]]" || reportCount(orphanJob) != 0 {
		t.Fatal(string(noEvidence))
	}
	stillLive := runDocker("exec", names[idA], "python", "-c", "import os,sys; p=int(sys.argv[1]); c=int(sys.argv[2]); assert os.getpgid(c)==p; print(p,c)", fmt.Sprint(oldPID), strings.TrimSpace(string(child)))
	takeoverMS := time.Since(killedAt).Milliseconds()
	postJob := newJob("after-orphan", orphan, 1)
	add(postJob, 1)
	dispatch(1)
	wait(t, ctx, 5*time.Second, func() bool {
		out := sqlite(idA, "SELECT state FROM journal_receipts WHERE json_extract(cast(body as text),'$.manifest_id')=CAST(? AS INTEGER)", fmt.Sprint(postJob))
		return strings.TrimSpace(string(out)) == "[[\"REGISTERED\"]]"
	})
	time.Sleep(time.Second)
	var frozenGrants int
	must(t, db.QueryRowContext(ctx, "SELECT count(*) FROM execution_units u JOIN execution_start_grants g ON g.attempt_id=u.current_attempt_id WHERE u.job_id=?", postJob).Scan(&frozenGrants))
	if frozenGrants != 0 {
		t.Fatal("frozen volume resumed launch", frozenGrants)
	}
	evidence(t, dir, "wp2-linux-orphan", map[string]any{"executor_sigkill_pid": readPID, "term_marker": true, "offline_takeover_ms": takeoverMS, "post_takeover_job": postJob, "post_takeover_new_grants": frozenGrants, "executor_before_sigkill": strings.TrimSpace(string(beforeKill)), "old_root": oldPID, "group_after_kill": strings.TrimSpace(string(live)),
		"group_after_takeover": strings.TrimSpace(string(stillLive)), "stop": orphanStop, "old_launch": oldLaunch, "old_volume": oldVolume, "old_epoch": oldEpoch, "new_epoch": oldEpoch + 1, "state": "UNCERTAIN", "local_safety_evidence": 0})
	if wp3 {
		// 独立查询持久终态和确认记录，避免用生产投影证明生产投影。
		type lifecycleRow struct {
			Job, Unit, Attempt, GrantEpoch, AcceptedEpoch                  int64
			JobState, UnitState, AttemptState, MessageID, Executor, Volume string
			Outbox, Launch, Stop, ResultDigest, SafetyDigest, Decision     string
		}
		wantStates := map[int64]string{jobA: "CANCELLED", jobB: "FAILED", plannerJob: "FAILED", orphanJob: "CANCELLING"}
		var lifecycle []lifecycleRow
		for _, job := range []int64{jobA, jobB, plannerJob, orphanJob} {
			rows, err := db.QueryContext(ctx, `SELECT j.id,u.id,a.id,a.executor_session_epoch,COALESCE(s.accepted_epoch,0),
 j.status,u.status,a.status,o.message_id,a.executor_id,COALESCE(r.volume_id,''),o.status,COALESCE(g.launch_id,''),
 COALESCE(stop.request_id,''),COALESCE(HEX(t.digest),''),COALESCE(HEX(s.digest),''),COALESCE(s.decision,'')
 FROM jobs j JOIN execution_units u ON u.job_id=j.id JOIN execution_attempts a ON a.id=u.current_attempt_id
 JOIN outbox_events o ON o.attempt_id=a.id AND o.command_kind='EXECUTE'
 LEFT JOIN execution_start_grants g ON g.attempt_id=a.id LEFT JOIN execution_receipts r ON r.message_id=o.message_id
 LEFT JOIN execution_reports t ON t.attempt_id=a.id AND t.report_seq=1
 LEFT JOIN execution_safety_evidence s ON s.attempt_id=a.id LEFT JOIN job_stops stop ON stop.job_id=j.id
 WHERE j.id=? ORDER BY u.plan_key`, job)
			must(t, err)
			var inspected []lifecycleRow
			for rows.Next() {
				var x lifecycleRow
				must(t, rows.Scan(&x.Job, &x.Unit, &x.Attempt, &x.GrantEpoch, &x.AcceptedEpoch, &x.JobState, &x.UnitState,
					&x.AttemptState, &x.MessageID, &x.Executor, &x.Volume, &x.Outbox, &x.Launch, &x.Stop, &x.ResultDigest, &x.SafetyDigest, &x.Decision))
				inspected = append(inspected, x)
			}
			must(t, rows.Err())
			must(t, rows.Close())
			expected := map[int64]int{jobA: len(planA.Items), jobB: len(planB.Items), plannerJob: 1, orphanJob: 1}
			if len(inspected) != expected[job] {
				t.Fatal(job, len(inspected), expected[job])
			}
			for _, x := range inspected {
				if x.JobState != wantStates[job] || x.Outbox == "PENDING" || x.Outbox == "CLAIMED" {
					t.Fatal(x)
				}
				if job == orphanJob {
					if x.Launch != oldLaunch || x.SafetyDigest != "" || x.ResultDigest != "" || x.AcceptedEpoch != 0 {
						t.Fatal(x)
					}
				} else if x.Launch != "" {
					if x.Decision != "SAFE" || x.SafetyDigest == "" || x.Volume == "" || x.AcceptedEpoch < x.GrantEpoch {
						t.Fatal(x)
					}
					wait(t, ctx, 6*time.Second, func() bool {
						local := sqlite(x.Executor, `SELECT p.decision,COALESCE(hex(t.report_digest),'') FROM journal_receipts j
 LEFT JOIN journal_reporting t USING(seq) JOIN journal_safety_reporting p USING(seq)
 WHERE j.message_id=? AND p.acknowledged_us IS NOT NULL AND hex(p.receipt_digest)=?`, x.MessageID, x.SafetyDigest)
						var receipts [][]string
						return json.Unmarshal(local, &receipts) == nil && len(receipts) == 1 &&
							receipts[0][0] == "SAFE" && receipts[0][1] == x.ResultDigest
					})
				} else if x.AttemptState != "REVOKED" || x.ResultDigest != "" || x.SafetyDigest != "" {
					t.Fatal(x)
				}
				lifecycle = append(lifecycle, x)
			}
		}
		evidence(t, dir, "wp4-lifecycle-audit", lifecycle)
	}
}
