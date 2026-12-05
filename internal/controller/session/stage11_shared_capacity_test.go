package session

import (
	"context"
	"encoding/json"
	"fmt"
	amqp "github.com/rabbitmq/amqp091-go"
	"os"
	"testing"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/controller/generation"
	"github.com/gemhr/TaskMesh/internal/controller/outbox"
	"github.com/gemhr/TaskMesh/internal/platform/broker"
)

func TestSharedSchedulingCapacity(t *testing.T) {
	_, db, dir := real(t)
	ctx, cancel := context.WithTimeout(t.Context(), 14*time.Minute)
	defer cancel()
	api := spawn(t, ctx, dir, "capacity-api", "api", "TASKMESH_METRICS_ADDR="+os.Getenv("TASKMESH_STAGE11_API_METRICS"))
	api.ready(t, ctx, `"msg":"service_started"`)
	p := spawn(t, ctx, dir, "capacity-controller-a", "controller", "TASKMESH_METRICS_ADDR="+os.Getenv("TASKMESH_STAGE11_CONTROLLER_METRICS"))
	p.ready(t, ctx, `"msg":"service_started"`)
	q := spawn(t, ctx, dir, "capacity-controller-b", "controller", "TASKMESH_GRPC_ADDR="+os.Getenv("TASKMESH_STAGE11_SECOND_GRPC"), "TASKMESH_METRICS_ADDR="+os.Getenv("TASKMESH_STAGE11_SECOND_METRICS"))
	q.ready(t, ctx, `"msg":"service_started"`)
	c := client(t, os.Getenv("TASKMESH_GRPC_ADDR"))
	reg := request("shared-capacity", 1)
	ss, err := c.RegisterExecutor(ctx, reg)
	must(t, err)
	keepWP3Lease(t, ctx, c, reg, ss)
	id := authIdentity(reg, ss)
	conn, err := broker.Dial(ctx, 3*time.Second)
	must(t, err)
	defer conn.Close()
	ch, err := conn.Channel()
	must(t, err)
	queue, err := broker.Declare(ch, reg.ExecutorId)
	must(t, err)
	defer ch.Close()
	must(t, ch.Qos(64, 0, false))
	deliveries, err := ch.ConsumeWithContext(ctx, queue, "shared-capacity", false, false, false, false, nil)
	must(t, err)
	resources, manual, blocked := 3000, 5000, 100
	if os.Getenv("TASKMESH_WP4_CAPACITY_SMALL") == "1" {
		resources, manual, blocked = 60, 96, 8
	}
	_, err = db.ExecContext(ctx, `INSERT INTO environment_resources(resource_key,resource_type,capability,executor_id,health)
 WITH digits AS (SELECT 0 n UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL
 SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9)
 SELECT CONCAT('shared-scale-',x.n),'controlled-sql','shared-scale',?,IF(x.n=?,'UNHEALTHY','HEALTHY')
 FROM (SELECT a.n+10*b.n+100*c.n+1000*d.n n FROM digits a CROSS JOIN digits b CROSS JOIN digits c CROSS JOIN digits d) x
 WHERE x.n<? ORDER BY x.n`, reg.ExecutorId, resources-1, resources)
	must(t, err)
	rows, err := db.QueryContext(ctx, "SELECT id FROM environment_resources ORDER BY id")
	must(t, err)
	var ids []int64
	for rows.Next() {
		var n int64
		must(t, rows.Scan(&n))
		ids = append(ids, n)
	}
	must(t, rows.Err())
	must(t, rows.Close())
	if len(ids) != resources {
		t.Fatal(len(ids))
	}
	token := os.Getenv("TASKMESH_SHARED_SUBMIT_TOKEN")
	start := time.Now()
	var arrival []map[string]any
	feed := func(source string, n int) {
		for begin := 0; begin < n; begin += 64 {
			var envs []generation.EnvironmentPlan
			for i := begin; i < min(begin+64, n); i++ {
				plan := generation.EnvironmentPlan{ResourceType: controlledResource, Capability: "shared-scale", Source: source, Cases: []string{"case"}}
				if source == "CI" {
					plan.Versions = []string{"v1", "v2", "v3"}
					plan.ResourceIDs = []int64{ids[i%(resources-1)]}
				} else {
					plan.Versions = []string{"v1"}
					plan.Priority = [...]string{"LOW", "NORMAL", "NORMAL", "HIGH"}[i%4]
					// 前 100 条针对不可用资源，其余包括指定、双候选和热点。
					target := (i * 37) % (resources - 1)
					if i < blocked {
						target = resources - 1
					} else if i%10 == 0 {
						target = i % 12
					}
					plan.ResourceIDs = []int64{ids[target]}
					if i >= blocked && i%2 == 0 {
						plan.ResourceIDs = append(plan.ResourceIDs, ids[(target+71)%(resources-1)])
					}
				}
				envs = append(envs, plan)
			}
			key := fmt.Sprintf("scale-%s-%d", source, begin)
			var job int64
			wait(t, ctx, 15*time.Second, func() bool {
				status, ack := postShared(t, ctx, key, token, envs)
				if status != 202 && status != 503 && status != 429 {
					t.Fatal(status, key)
				}
				job = ack
				return status == 202
			})
			arrival = append(arrival, map[string]any{"source": source, "offset_s": time.Since(start).Seconds(), "job": job, "requests": len(envs)})
		}
	}
	feed("CI", resources)
	feed("MANUAL", manual)
	evidence(t, dir, "shared-scale-arrivals", arrival)
	offered := resources*3 + manual - blocked
	type command struct {
		claim           outbox.Claim
		resource, token int64
	}

	var calls fleetSamples
	seen := make(map[int64]bool, offered)
	for done := 0; done < offered; {
		var batch []amqp.Delivery
		select {
		case first, ok := <-deliveries:
			if !ok {
				t.Fatal("synthetic delivery stream ended", done, ctx.Err())
			}
			batch = append(batch, first)
		case <-ctx.Done():
			t.Fatal("completed", done, "of", offered, ctx.Err())
		}
	collect:
		for len(batch) < 64 {
			select {
			case d, ok := <-deliveries:
				if !ok {
					t.Fatal("synthetic delivery stream ended", done)
				}
				batch = append(batch, d)
			default:
				break collect
			}
		}
		var commands []command
		for _, d := range batch {
			var x generation.Envelope
			must(t, json.Unmarshal(d.Body, &x))
			if x.MessageID != d.MessageId || x.ExecutorID != id.ExecutorId || x.Epoch != id.SessionEpoch || x.Kind != "EXECUTE" || x.ResourceID < 1 {
				t.Fatal("unexpected delivery identity", x)
			}
			if seen[x.AttemptID] {
				continue
			}
			seen[x.AttemptID] = true
			v := command{claim: outbox.Claim{AttemptID: x.AttemptID, UnitID: x.UnitID, ExecutorEpoch: x.Epoch, ManifestID: x.ManifestID, Envelope: d.Body}, resource: x.ResourceID, token: x.ResourceToken}
			v.claim.MessageID = d.MessageId
			commands = append(commands, v)
		}
		sequenceFan(t, len(commands), 4, func(i int) {
			v := commands[i]
			var r *pb.ReportExecutionRequest
			must(t, mixedTry(ctx, &calls, func(call context.Context) error {
				var err error
				r, err = prepareReport(call, c, id, v.claim, v.claim.AttemptID)
				return err
			}))
			must(t, mixedTry(ctx, &calls, func(call context.Context) error {
				_, err := c.AccessResource(call, &pb.ResourceAccessRequest{Session: id, JobId: v.claim.ManifestID, ExecutionUnitId: v.claim.UnitID, AttemptId: v.claim.AttemptID, ResourceId: v.resource, ResourceFencingToken: v.token, LaunchId: r.Report.LaunchId})
				return err
			}))
			r = caseReport(t, r, []string{"PASS"}, "")
			must(t, mixedTry(ctx, &calls, func(call context.Context) error { _, err := c.ReportExecution(call, r); return err }))
			proof := safetyRequest(t, id, safetyFact(r.Report))
			must(t, mixedTry(ctx, &calls, func(call context.Context) error { _, err := c.ReportStopEvidence(call, proof); return err }))
		})
		for _, d := range batch {
			must(t, d.Ack(false))
		}
		done += len(commands)
		if done%512 < len(commands) {
			t.Log("accepted T8/T10", done, "of", offered)
		}
	}
	var settled, pending, bad int
	var occupied, overlap, deliveriesLeft int
	wait(t, ctx, 45*time.Second, func() bool {
		return db.QueryRowContext(ctx, "SELECT COUNT(*) FROM resource_safety_settlements").Scan(&settled) == nil && settled == offered
	})
	must(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM environment_runs WHERE status='PLANNED' AND source='MANUAL'").Scan(&pending))
	must(t, db.QueryRowContext(ctx, `SELECT COUNT(*) FROM execution_attempts a JOIN execution_units u ON u.id=a.execution_unit_id JOIN environment_runs e ON e.id=u.environment_run_id
 LEFT JOIN resource_leases l ON l.resource_id=a.resource_id AND l.fencing_token=a.resource_fencing_token
 LEFT JOIN execution_start_grants g ON g.attempt_id=a.id LEFT JOIN execution_reports r ON r.attempt_id=a.id AND r.report_seq=1
 LEFT JOIN resource_safety_settlements z ON z.attempt_id=a.id
 WHERE l.environment_run_id<>e.id OR l.session_epoch<>a.executor_session_epoch OR l.resource_id IS NULL OR g.launch_id IS NULL
 OR r.launch_id IS NULL OR r.launch_id<>g.launch_id OR z.attempt_id IS NULL
 OR e.candidate_resource_ids IS NOT NULL AND NOT JSON_CONTAINS(e.candidate_resource_ids,CAST(a.resource_id AS JSON))`).Scan(&bad))
	wait(t, ctx, 15*time.Second, func() bool {
		return db.QueryRowContext(ctx, "SELECT COUNT(*) FROM environment_resources WHERE environment_run_id IS NOT NULL").Scan(&occupied) == nil && occupied == 0
	})
	must(t, db.QueryRowContext(ctx, `WITH by_lease AS (
 SELECT l.resource_id,l.fencing_token,l.allocated_at,MAX(z.settled_at) settled_at FROM resource_leases l
 JOIN resource_safety_settlements z ON z.resource_id=l.resource_id AND z.fencing_token=l.fencing_token
 GROUP BY l.resource_id,l.fencing_token,l.allocated_at
 ), points AS (
 SELECT allocated_at,LAG(settled_at) OVER(PARTITION BY resource_id ORDER BY fencing_token) prior_settlement FROM by_lease
 ) SELECT COUNT(*) FROM points WHERE prior_settlement>allocated_at`).Scan(&overlap))
	info, err := ch.QueueInspect(queue)
	must(t, err)
	deliveriesLeft = info.Messages
	if pending != blocked || bad != 0 || overlap != 0 || deliveriesLeft != 0 {
		t.Fatal(settled, pending, bad, overlap, deliveriesLeft)
	}
	results, err := db.QueryContext(ctx, `SELECT e.source,e.base_priority,e.id,
 TIMESTAMPDIFF(MICROSECOND,e.resource_wait_started_at,COALESCE(l.allocated_at,UTC_TIMESTAMP(6))),l.allocated_at IS NOT NULL
 FROM environment_runs e LEFT JOIN resource_leases l ON l.environment_run_id=e.id ORDER BY e.id`)
	must(t, err)
	defer results.Close()
	var waitSamples []map[string]any
	for results.Next() {
		var source string
		var priority int
		var env, us int64
		var allocated bool
		must(t, results.Scan(&source, &priority, &env, &us, &allocated))
		waitSamples = append(waitSamples, map[string]any{"source": source, "base": priority, "environment": env, "wait_us": us, "allocated": allocated})
	}
	must(t, results.Err())
	evidence(t, dir, "shared-scale-wait-samples", waitSamples)
	evidence(t, dir, "shared-scale-reconciliation", map[string]any{"resources": resources, "ci_environments": resources, "manual": manual, "blocked": pending,
		"t8_t10": settled, "binding_mismatches": bad, "occupied_at_end": occupied, "ownership_overlap": overlap, "queue_ready_at_end": deliveriesLeft, "seconds": time.Since(start).Seconds(), "controller_pids": []int{p.cmd.Process.Pid, q.cmd.Process.Pid},
		"rpc": calls.record(), "linux_evidence_fixture": true, "real_rabbitmq": true, "consumer_ack_after_t8_t10": true})
}
