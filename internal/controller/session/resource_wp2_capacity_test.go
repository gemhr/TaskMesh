package session

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/gemhr/TaskMesh/internal/controller/scheduler"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
)

func TestControlledResourceCapacity(t *testing.T) {
	ctx, db, dir := real(t)
	svc := New(db)
	c := client(t, serveFixture(t, ctx, svc))
	reg := request("wp2-resource-capacity", 1)
	registered, err := c.RegisterExecutor(ctx, reg)
	must(t, err)
	keepWP3Lease(t, ctx, c, reg, registered)
	session := authIdentity(reg, registered)
	cat := scheduler.New(db)
	pct := func(x []int64) [3]int64 {
		slices.Sort(x)
		return [3]int64{x[(len(x)*50-1)/100], x[(len(x)*95-1)/100], x[(len(x)*99-1)/100]}
	}
	var seq int64
	for _, n := range []int{100, 1000} {
		cap := fmt.Sprintf("capacity-%d", n)
		job, _ := controlledPlan(t, ctx, db, cap, n, 1)
		rows, e := db.QueryContext(ctx, "SELECT id FROM environment_runs WHERE job_id=? ORDER BY id", job)
		must(t, e)
		var environments []int64
		for rows.Next() {
			var env int64
			must(t, rows.Scan(&env))
			environments = append(environments, env)
		}
		must(t, rows.Err())
		must(t, rows.Close())
		resources := make([]int64, n)
		for i := range resources {
			resources[i], e = cat.RegisterResource(ctx, fmt.Sprintf("%s-%d", cap, i), controlledResource, cap, session.ExecutorId)
			must(t, e)
			must(t, cat.SetHealth(ctx, resources[i], "HEALTHY"))
		}
		if len(environments) != n {
			t.Fatal(len(environments))
		}
		start := time.Now()
		before := db.Stats()
		phases := map[string][]int64{}
		for i, env := range environments {
			seq++
			r, k := boundResource(t, ctx, db, c, session, job, env, resources[i], seq)
			at := time.Now()
			_, e = c.AccessResource(ctx, k)
			must(t, e)
			phases["gate_us"] = append(phases["gate_us"], time.Since(at).Microseconds())
			stale := proto.CloneOf(k)
			stale.ResourceFencingToken++
			at = time.Now()
			_, e = c.AccessResource(ctx, stale)
			expectControl(t, e, codes.FailedPrecondition)
			phases["future_rejected_us"] = append(phases["future_rejected_us"], time.Since(at).Microseconds())
			k.Renew = true
			at = time.Now()
			_, e = c.AccessResource(ctx, k)
			must(t, e)
			phases["renew_us"] = append(phases["renew_us"], time.Since(at).Microseconds())
			_, e = c.ReportExecution(ctx, r)
			must(t, e)
			at = time.Now()
			_, e = c.ReportStopEvidence(ctx, safetyRequest(t, session, safetyFact(r.Report)))
			must(t, e)
			phases["linux_evidence_us"] = append(phases["linux_evidence_us"], time.Since(at).Microseconds())
			at = time.Now()
			must(t, svc.settleControlledResource(ctx, job, env, resources[i]))
			phases["settle_us"] = append(phases["settle_us"], time.Since(at).Microseconds())
		}
		after := db.Stats()
		var total, mismatch, held int
		must(t, db.QueryRowContext(ctx, `SELECT COUNT(*),COALESCE(SUM(COALESCE(p.digest<>UNHEX(SHA2(p.body,256)) OR p.resource_id<>a.resource_id
 OR p.fencing_token<>a.resource_fencing_token OR o.cleaned_at IS NULL,1)),0)
 FROM execution_units u JOIN execution_attempts a ON a.id=u.current_attempt_id LEFT JOIN controlled_resource_operations o ON o.attempt_id=a.id
 LEFT JOIN resource_safety_settlements p ON p.attempt_id=a.id WHERE u.job_id=?`, job).Scan(&total, &mismatch))
		must(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM environment_resources WHERE capability=? AND state<>'AVAILABLE'", cap).Scan(&held))
		if total != n || mismatch != 0 || held != 0 {
			t.Fatal(total, mismatch, held)
		}
		seconds := time.Since(start).Seconds()
		pxx := map[string][3]int64{}
		rates := map[string]float64{}
		for phase, values := range phases {
			var duration int64
			for _, v := range values {
				duration += v
			}
			pxx[phase] = pct(values)
			rates[phase] = float64(n) * 1e6 / float64(duration)
		}
		evidence(t, dir, cap, map[string]any{"resources": n, "seconds": seconds, "full_fixture_rate": float64(n) / seconds,
			"pxx_microseconds": pxx, "sequential_phase_rate_estimate": rates, "mismatch": mismatch, "pending": held,
			"pool_waits": after.WaitCount - before.WaitCount, "pool_wait_us": (after.WaitDuration - before.WaitDuration).Microseconds(),
			"synthetic_linux_observations": true, "formal_t4_t7_t8_t10": true})
	}
}
