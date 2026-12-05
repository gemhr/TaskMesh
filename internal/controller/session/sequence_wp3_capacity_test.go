package session

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/controller/aggregation"
	"github.com/gemhr/TaskMesh/internal/controller/outbox"
	"github.com/gemhr/TaskMesh/internal/controller/scheduler"
	"github.com/gemhr/TaskMesh/internal/platform/mysql"
	"google.golang.org/protobuf/proto"
)

func sequenceFan(t *testing.T, n, workers int, fn func(int)) {
	t.Helper()
	jobs := make(chan int, n)
	for i := range n {
		jobs <- i
	}
	close(jobs)
	var g sync.WaitGroup
	for range workers {
		g.Go(func() {
			for i := range jobs {
				fn(i)
			}
		})
	}
	g.Wait()
	if t.Failed() {
		t.FailNow()
	}
}

func TestEnvironmentSequenceCapacity(t *testing.T) {
	_, db, dir := real(t)
	ctx, cancel := context.WithTimeout(t.Context(), 16*time.Minute)
	defer cancel()
	n := 3000
	if os.Getenv("TASKMESH_WP3_SMALL_CAPACITY") == "1" {
		n = 100
	}
	started := time.Now()
	p := makeSequencePlan(n, 100, "night")
	job := generateSequence(t, ctx, db, "capacity", p)
	cfg, err := mysql.FromEnv()
	must(t, err)
	cfg.InterpolateParams = true
	cfg.MaxOpen, cfg.MaxIdle = LeasePoolOpen, LeasePoolIdle
	leaseDB, err := mysql.Open(ctx, cfg)
	must(t, err)
	defer leaseDB.Close()
	s := NewWithLeasePool(db, leaseDB)
	c := client(t, serveFixture(t, ctx, s))
	reg := request("wp3-sequence-capacity", 1)
	live, err := c.RegisterExecutor(ctx, reg)
	must(t, err)
	keepWP3Lease(t, ctx, c, reg, live)
	identity := authIdentity(reg, live)
	for i := 0; i < n; i += 200 {
		keys := make([]string, min(200, n-i))
		for j := range keys {
			keys[j] = fmt.Sprintf("capacity-%05d", i+j)
		}
		raw, err := json.Marshal(keys)
		must(t, err)
		_, err = db.ExecContext(ctx, `INSERT INTO environment_resources(resource_key,resource_type,capability,executor_id,health)
 SELECT k.id,'controlled-sql','night',?,'HEALTHY' FROM JSON_TABLE(?,'$[*]' COLUMNS(id VARCHAR(128) PATH '$')) k`, identity.ExecutorId, string(raw))
		must(t, err)
	}
	var envs, resources []int64
	for _, set := range []struct {
		q   string
		out *[]int64
	}{{"SELECT id FROM environment_runs ORDER BY id", &envs}, {"SELECT id FROM environment_resources ORDER BY id", &resources}} {
		rows, err := db.QueryContext(ctx, set.q)
		must(t, err)
		for rows.Next() {
			var id int64
			must(t, rows.Scan(&id))
			*set.out = append(*set.out, id)
		}
		must(t, rows.Err())
		must(t, rows.Close())
	}
	if len(envs) != n || len(resources) != n {
		t.Fatal(len(envs), len(resources))
	}
	setup := time.Since(started)
	sch := scheduler.New(db)
	store := outbox.NewResourceStore(db)
	before := db.Stats()
	results := make([]string, 100)
	for i := range results {
		results[i] = "PASS"
	}
	var phases []map[string]any
	var archiveReport *pb.ReportExecutionRequest
	var calls fleetSamples
	for ordinal := 0; ordinal < 3; ordinal++ {
		at := time.Now()
		byAttempt := make(map[int64]int, n)
		ids := make([]int64, n)
		sequenceFan(t, n, 6, func(i int) {
			b, e := sch.Allocate(ctx, scheduler.Candidate{Job: job, Environment: envs[i], Resource: resources[i], Executor: identity.ExecutorId, Epoch: identity.SessionEpoch, Ordinal: ordinal})
			must(t, e)
			if b.Token != 1 {
				t.Fatal(b)
			}
			ids[i] = b.Attempt
		})
		for i, v := range ids {
			byAttempt[v] = i
		}
		allocation := time.Since(at)
		at = time.Now()
		var claims []outbox.Claim
		for len(claims) < n {
			batch, _, e := store.ClaimBatch(ctx, "night-fixture", 64, time.Minute)
			must(t, e)
			if len(batch) == 0 {
				t.Fatal("missing dispatchable successor", ordinal, len(claims))
			}
			observations := make([]outbox.Observation, len(batch))
			for j, x := range batch {
				observations[j] = outbox.Observation{Ownership: x.Ownership, Outcome: outbox.ObservedRouted}
			}
			_, _, e = store.SettleBatch(ctx, observations)
			must(t, e)
			claims = append(claims, batch...)
		}
		dispatch := time.Since(at)
		at = time.Now()
		sequenceFan(t, n, 5, func(i int) {
			claim := claims[i]
			cidx, ok := byAttempt[claim.AttemptID]
			if !ok {
				t.Fatal(claim.AttemptID)
			}
			var report *pb.ReportExecutionRequest
			must(t, mixedTry(ctx, &calls, func(call context.Context) error {
				var err error
				report, err = prepareReport(call, c, identity, claim, int64(1+ordinal*n+i))
				return err
			}))
			key := &pb.ResourceAccessRequest{Session: identity, JobId: job, ExecutionUnitId: report.Report.ExecutionUnitId, AttemptId: claim.AttemptID,
				ResourceId: resources[cidx], ResourceFencingToken: 1, LaunchId: report.Report.LaunchId}
			must(t, mixedTry(ctx, &calls, func(call context.Context) error {
				_, err := c.AccessResource(call, key)
				return err
			}))
			if i%32 == 0 {
				renew := proto.CloneOf(key)
				renew.Renew = true
				must(t, mixedTry(ctx, &calls, func(call context.Context) error {
					_, err := c.AccessResource(call, renew)
					return err
				}))
			}
			report = caseReport(t, report, results, "")
			if ordinal == 0 && i == 0 {
				archiveReport = report
			}
			must(t, mixedTry(ctx, &calls, func(call context.Context) error {
				_, err := c.ReportExecution(call, report)
				return err
			}))
			safety := safetyRequest(t, identity, safetyFact(report.Report))
			must(t, mixedTry(ctx, &calls, func(call context.Context) error {
				_, err := c.ReportStopEvidence(call, safety)
				return err
			}))
			must(t, s.settleControlledResource(ctx, job, envs[cidx], resources[cidx]))
		})
		phase := map[string]any{"ordinal": ordinal, "allocations": n, "allocate_seconds": allocation.Seconds(), "allocate_per_s": float64(n) / allocation.Seconds(),
			"simulated_t6_seconds": dispatch.Seconds(), "executed_and_settled_seconds": time.Since(at).Seconds()}
		t.Log(phase)
		phases = append(phases, phase)
	}
	must(t, aggregation.FinalizeJob(ctx, db, job))
	var jobState string
	must(t, db.QueryRowContext(ctx, "SELECT status FROM jobs WHERE id=?", job).Scan(&jobState))
	var versionCount, badBinding, overlap int
	must(t, db.QueryRowContext(ctx, `SELECT COUNT(*),COALESCE(SUM(
 NOT COALESCE((a.id IS NOT NULL AND a.attempt_no=1 AND a.resource_fencing_token=1 AND l.environment_run_id=e.id AND a.executor_session_epoch=l.session_epoch
 AND o.status='PUBLISHED' AND rc.attempt_id IS NOT NULL AND g.launch_id=op.launch_id AND t.launch_id=g.launch_id AND t.conclusion='FINISHED'
 AND f.launch_id=g.launch_id AND p.resource_id=l.resource_id AND p.fencing_token=l.fencing_token AND p.digest=UNHEX(SHA2(p.body,256))
 AND op.cleaned_at IS NOT NULL AND e.status='COMPLETED' AND rr.state='AVAILABLE' AND rr.environment_run_id IS NULL),0)),0),
 COALESCE(SUM(COALESCE(op.started_at<prior.cleaned_at,0)),0)
 FROM execution_units u JOIN environment_runs e ON e.id=u.environment_run_id
 LEFT JOIN execution_attempts a ON a.id=u.current_attempt_id
 LEFT JOIN resource_leases l ON l.resource_id=a.resource_id AND l.fencing_token=a.resource_fencing_token
 LEFT JOIN environment_resources rr ON rr.id=a.resource_id LEFT JOIN outbox_events o ON o.attempt_id=a.id AND o.command_kind='EXECUTE'
 LEFT JOIN execution_receipts rc ON rc.attempt_id=a.id AND rc.message_id=o.message_id LEFT JOIN execution_start_grants g ON g.attempt_id=a.id
 LEFT JOIN execution_reports t ON t.attempt_id=a.id AND t.report_seq=1 LEFT JOIN execution_safety_evidence f ON f.attempt_id=a.id
 LEFT JOIN controlled_resource_operations op ON op.attempt_id=a.id LEFT JOIN resource_safety_settlements p ON p.attempt_id=a.id
 LEFT JOIN execution_units prev ON prev.environment_run_id=e.id AND prev.version_ordinal=u.version_ordinal-1
 LEFT JOIN controlled_resource_operations prior ON prior.attempt_id=prev.current_attempt_id WHERE u.job_id=?`, job).Scan(&versionCount, &badBinding, &overlap))
	var caseCount, badCases, history, leases, continues int
	must(t, db.QueryRowContext(ctx, `SELECT COUNT(*),COALESCE(SUM(COALESCE(c.state<>'RECORDED' OR c.outcome<>'PASS' OR h.outcome<>c.outcome,1)),0),COUNT(h.attempt_id)
 FROM case_executions c JOIN execution_units u ON u.id=c.execution_unit_id LEFT JOIN case_result_history h ON h.attempt_id=u.current_attempt_id AND h.case_ordinal=c.case_ordinal
 WHERE u.job_id=?`, job).Scan(&caseCount, &badCases, &history))
	must(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM resource_leases").Scan(&leases))
	must(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM version_gate_decisions WHERE decision='CONTINUE'").Scan(&continues))
	if jobState != "COMPLETED" || versionCount != 3*n || badBinding != 0 || overlap != 0 || caseCount != 300*n || history != caseCount || badCases != 0 || leases != n || continues != 2*n {
		t.Fatal(jobState, versionCount, badBinding, overlap, caseCount, history, badCases, leases, continues)
	}
	var explain string
	must(t, db.QueryRowContext(ctx, `EXPLAIN FORMAT=JSON SELECT id FROM execution_units WHERE environment_run_id=? AND version_ordinal=?`, envs[0], 2).Scan(&explain))
	var size int64
	must(t, db.QueryRowContext(ctx, `SELECT COALESCE(SUM(DATA_LENGTH+INDEX_LENGTH),0) FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME IN ('case_executions','case_result_history')`).Scan(&size))
	after := db.Stats()
	evidence(t, dir, "sequence-capacity", map[string]any{"setup_seconds": setup.Seconds(), "total_seconds": time.Since(started).Seconds(), "environments": n, "versions": versionCount, "cases": caseCount,
		"immutable_case_history": history, "case_tables_estimated_bytes": size, "case_mismatch": badCases, "binding_mismatch": badBinding, "illegal_overlap": overlap,
		"leases": leases, "handoffs": continues, "rpc": calls.record(), "job_state": jobState, "phases": phases, "pool_waits": after.WaitCount - before.WaitCount,
		"pool_wait_us": (after.WaitDuration - before.WaitDuration).Microseconds(), "version_lookup_explain": json.RawMessage(explain),
		"simulated_linux_and_rabbitmq_deliveries": true, "compound_digest_sample": fmt.Sprintf("%x", sha256.Sum256([]byte(explain)))})
	if os.Getenv("TASKMESH_STAGE11_ARCHIVE_VERIFY") == "1" {
		verifyStage11Archive(t, ctx, db, dir, c, archiveReport, int64(caseCount), n == 100)
	}
}
