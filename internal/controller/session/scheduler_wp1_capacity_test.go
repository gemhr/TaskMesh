package session

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/gemhr/TaskMesh/internal/platform/broker"
)

func TestSchedulerWP1Capacity(t *testing.T) {
	ctx, db, dir := real(t)
	c := client(t, serveFixture(t, ctx, New(db)))
	r := request("stage9-wp1-capacity", 1)
	s, err := c.RegisterExecutor(ctx, r)
	must(t, err)
	keepWP3Lease(t, ctx, c, r, s)
	conn, err := broker.Dial(ctx, 5*time.Second)
	must(t, err)
	defer conn.Close()
	ch, err := conn.Channel()
	must(t, err)
	defer ch.Close()
	queue, err := broker.Declare(ch, r.ExecutorId)
	must(t, err)
	caps := []struct {
		name                    string
		environments, resources int
	}{{"small", 334, 334}, {"night", 3334, 3000}}
	jobs := make([]int64, len(caps))
	for i, x := range caps {
		jobs[i], _ = versionPlan(t, ctx, db, "capacity-"+x.name, x.name, x.environments, true)
		for start := 0; start < x.resources; start += 200 {
			keys := make([]string, min(200, x.resources-start))
			for j := range keys {
				keys[j] = fmt.Sprintf("%s-%04d", x.name, start+j)
			}
			raw, e := json.Marshal(keys)
			must(t, e)
			_, e = db.ExecContext(ctx, `INSERT INTO environment_resources(resource_key,resource_type,capability,executor_id,health)
    SELECT k.id,'bb',?,?,'HEALTHY' FROM JSON_TABLE(?,'$[*]' COLUMNS(id VARCHAR(128) PATH '$')) k`, x.name, r.ExecutorId, string(raw))
			must(t, e)
		}
	}
	var candidatePlan, resourcePlan string
	must(t, db.QueryRowContext(ctx, `EXPLAIN FORMAT=JSON SELECT e.id FROM environment_runs e FORCE INDEX(environment_due)
 JOIN job_batches b ON b.job_id=e.job_id AND b.batch_no=e.batch_no
 WHERE e.status='PLANNED' AND e.job_id=? AND e.next_schedule_at<=UTC_TIMESTAMP(6) AND b.status='DONE'
 ORDER BY e.next_schedule_at,e.id LIMIT 1`, jobs[1]).Scan(&candidatePlan))
	must(t, db.QueryRowContext(ctx, `EXPLAIN FORMAT=JSON SELECT r.id FROM environment_resources r FORCE INDEX(resource_match)
 STRAIGHT_JOIN executor_nodes n ON n.id=r.executor_id WHERE r.resource_type='bb' AND r.capability='night' AND r.health='HEALTHY' AND r.state='AVAILABLE'
 AND n.lease_until>UTC_TIMESTAMP(6) ORDER BY r.id LIMIT 8`).Scan(&resourcePlan))
	started := time.Now()
	startStopController(t, ctx, dir, "resource-capacity-controller")
	after := make([]float64, len(caps))
	statuses := make([]map[string]any, len(caps))
	wait(t, ctx, 110*time.Second, func() bool {
		all := true
		for i, x := range caps {
			var n int
			must(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM environment_runs WHERE job_id=? AND status='ACTIVE'", jobs[i]).Scan(&n))
			if n == x.resources && after[i] == 0 {
				after[i] = time.Since(started).Seconds()
			}
			all = all && n == x.resources
		}
		return all
	})
	for i, x := range caps {
		var versions, blocked, bound, commands, mismatch, waiting int
		must(t, db.QueryRowContext(ctx, `SELECT COUNT(*),SUM(u.version_ordinal>0),COUNT(a.id),COUNT(o.message_id),
 SUM(IF(a.id IS NULL,0,COALESCE(l.fencing_token<>1 OR r.environment_run_id<>e.id OR r.capability<>e.capability
 OR r.health<>'HEALTHY' OR a.executor_id<>r.executor_id OR b.status<>'DONE' OR u.version_ordinal<>0 OR o.message_id IS NULL,1))),
 SUM(u.version_ordinal=0 AND a.id IS NULL)
 FROM execution_units u JOIN environment_runs e ON e.id=u.environment_run_id JOIN job_batches b ON b.job_id=e.job_id AND b.batch_no=e.batch_no
 LEFT JOIN execution_attempts a ON a.id=u.current_attempt_id
 LEFT JOIN resource_leases l ON l.resource_id=a.resource_id AND l.fencing_token=a.resource_fencing_token
 LEFT JOIN environment_resources r ON r.id=l.resource_id LEFT JOIN outbox_events o ON o.attempt_id=a.id
 WHERE u.job_id=?`, jobs[i]).Scan(&versions, &blocked, &bound, &commands, &mismatch, &waiting))
		if versions != 3*x.environments || blocked != 2*x.environments || bound != x.resources || commands != bound || mismatch != 0 || waiting != x.environments-bound {
			t.Fatal(versions, blocked, bound, commands, mismatch, waiting)
		}
		statuses[i] = map[string]any{"versions_planned": versions, "legally_schedulable": x.environments, "predecessor_waiting": blocked,
			"resource_waiting": waiting, "allocated": bound, "outbox": commands, "mismatch": mismatch, "seconds": after[i], "allocations_per_second": float64(bound) / after[i]}
	}
	wait(t, ctx, 12*time.Second, func() bool {
		var pending int
		must(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM outbox_events WHERE resource_dispatch=1 AND status<>'PUBLISHED'").Scan(&pending))
		return pending == 0
	})
	delivered, err := ch.QueueInspect(queue)
	must(t, err)
	if delivered.Messages != 3334 {
		t.Fatal(delivered.Messages)
	}
	evidence(t, dir, "resource-capacity", map[string]any{"workloads": statuses, "unique_ready_broker_messages": delivered.Messages,
		"candidate_explain": json.RawMessage(candidatePlan), "resource_explain": json.RawMessage(resourcePlan)})
}
