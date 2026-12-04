package session

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/controller/outbox"
	"github.com/gemhr/TaskMesh/internal/controller/scheduler"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type mixedSequence struct {
	job  int64
	node map[string]*pb.SessionIdentity
}

func prepareMixedSequence(t *testing.T, ctx context.Context, db *sql.DB, identities []*pb.SessionIdentity) *mixedSequence {
	const n = 32
	m := &mixedSequence{job: generateSequence(t, ctx, db, "mixed-sequence", makeSequencePlan(n, 2, "mixed")), node: map[string]*pb.SessionIdentity{}}
	cat := scheduler.New(db)
	for i := range n {
		id := identities[100+i]
		r, err := cat.RegisterResource(ctx, fmt.Sprintf("mixed-%d", i), controlledResource, "mixed", id.ExecutorId)
		must(t, err)
		must(t, cat.SetHealth(ctx, r, "HEALTHY"))
		m.node[id.ExecutorId] = id
	}
	return m
}

func mixedTry(ctx context.Context, stats *fleetSamples, call func(context.Context) error) error {
	for i := 0; ; i++ {
		at := time.Now()
		window, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
		err := call(window)
		cancel()
		stats.save(err, at, i > 0)
		switch status.Code(err) {
		case codes.Unavailable, codes.ResourceExhausted, codes.DeadlineExceeded:
			if i >= 9 {
				return err
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Duration(25+i*25) * time.Millisecond):
			}
		default:
			return err
		}
	}
}

func (m *mixedSequence) run(t *testing.T, ctx context.Context, db *sql.DB, dir string, c pb.ExecutorControlClient, start, end time.Time) {
	t.Helper()
	store := outbox.NewResourceStore(db)
	var t7, access, renew, t8, t10 fleetSamples
	var seq int64
	var completedDuring, renewed, offered int
	type current struct {
		r *pb.ReportExecutionRequest
		k *pb.ResourceAccessRequest
	}
	for ordinal := 0; ordinal < 3; ordinal++ {
		batch := make([]current, 0, len(m.node))
		for len(batch) < len(m.node) {
			claims, _, err := store.ClaimBatch(ctx, "sequence-mixed", 8, time.Minute)
			must(t, err)
			if len(claims) == 0 {
				select {
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-time.After(25 * time.Millisecond):
				}
				continue
			}
			observations := make([]outbox.Observation, len(claims))
			for i, x := range claims {
				observations[i] = outbox.Observation{Ownership: x.Ownership, Outcome: outbox.ObservedRouted}
			}
			_, _, err = store.SettleBatch(ctx, observations)
			must(t, err)
			for _, claim := range claims {
				var token, resource int64
				var actual int
				must(t, db.QueryRowContext(ctx, `SELECT a.resource_id,a.resource_fencing_token,u.version_ordinal FROM execution_attempts a
 JOIN execution_units u ON u.id=a.execution_unit_id WHERE a.id=?`, claim.AttemptID).Scan(&resource, &token, &actual))
				if actual != ordinal || token != 1 {
					t.Fatal(actual, token)
				}
				seq++
				offered++
				identity := m.node[claim.ExecutorID]
				var r *pb.ReportExecutionRequest
				must(t, mixedTry(ctx, &t7, func(call context.Context) error {
					var e error
					r, e = prepareReport(call, c, identity, claim, seq)
					return e
				}))
				k := &pb.ResourceAccessRequest{Session: identity, JobId: m.job, ExecutionUnitId: r.Report.ExecutionUnitId, AttemptId: claim.AttemptID,
					ResourceId: resource, ResourceFencingToken: token, LaunchId: r.Report.LaunchId}
				must(t, mixedTry(ctx, &access, func(call context.Context) error { _, e := c.AccessResource(call, k); return e }))
				batch = append(batch, current{caseReport(t, r, []string{"PASS", "PASS"}, ""), k})
			}
		}
		if ordinal == 0 {
			// 保持首波真实受控操作跨过一个正式 30 秒续期点。
			if delay := time.Until(start.Add(32 * time.Second)); delay > 0 {
				select {
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-time.After(delay):
				}
			}
			for _, x := range batch {
				k := proto.CloneOf(x.k)
				k.Renew = true
				must(t, mixedTry(ctx, &renew, func(call context.Context) error { _, e := c.AccessResource(call, k); return e }))
				renewed++
			}
		}
		// 先发每批业务结果，再集中打开 T10 结算入口。
		for _, x := range batch {
			must(t, mixedTry(ctx, &t8, func(call context.Context) error { _, e := c.ReportExecution(call, x.r); return e }))
		}
		for _, x := range batch {
			proof := safetyRequest(t, x.r.Session, safetyFact(x.r.Report))
			must(t, mixedTry(ctx, &t10, func(call context.Context) error { _, e := c.ReportStopEvidence(call, proof); return e }))
			if time.Now().Before(end) {
				completedDuring++
			}
		}
	}
	wait(t, ctx, 15*time.Second, func() bool {
		var state string
		must(t, db.QueryRowContext(ctx, "SELECT status FROM jobs WHERE id=?", m.job).Scan(&state))
		return state == "COMPLETED"
	})
	var settled, leases, cases, illegal int
	must(t, db.QueryRowContext(ctx, `SELECT COUNT(p.attempt_id),COUNT(DISTINCT l.resource_id),
 COALESCE(SUM(NOT (l.environment_run_id=u.environment_run_id AND l.fencing_token=1 AND p.resource_id=l.resource_id)),0)
 FROM execution_units u JOIN execution_attempts a ON a.id=u.current_attempt_id
 JOIN resource_leases l ON l.resource_id=a.resource_id AND l.fencing_token=a.resource_fencing_token
 LEFT JOIN resource_safety_settlements p ON p.attempt_id=a.id WHERE u.job_id=?`, m.job).Scan(&settled, &leases, &illegal))
	must(t, db.QueryRowContext(ctx, `SELECT COUNT(*) FROM case_executions c JOIN execution_units u ON u.id=c.execution_unit_id
 WHERE u.job_id=? AND c.state='RECORDED'`, m.job).Scan(&cases))
	if settled != len(m.node)*3 || leases != len(m.node) || cases != settled*2 || illegal != 0 {
		t.Fatal(settled, leases, cases, illegal)
	}
	evidence(t, dir, "mixed-environment-sequence", map[string]any{"mapped_logical_resource_nodes": len(m.node), "offered_versions": offered,
		"linux_proof_accepted_in_timed_window": completedDuring, "drain_after_end_ms": max(0, time.Since(end).Milliseconds()),
		"eligible_renewals": renewed, "resource_t7": t7.record(), "resource_access": access.record(), "lease_renewal": renew.record(),
		"resource_t8": t8.record(), "linux_t10": t10.record(), "resource_final_settlements": settled, "resources": leases, "cases": cases, "binding_errors": illegal})
}
