package outbox

import (
	"context"

	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/gemhr/TaskMesh/internal/controller/generation"
	"github.com/gemhr/TaskMesh/internal/platform/broker"
	"github.com/gemhr/TaskMesh/internal/platform/mysql"
	"github.com/gemhr/TaskMesh/internal/platform/observability"
)

func TestWP3Capacity(t *testing.T) {
	ctx, db, ch, cfg := realDispatchFixture(t)
	ctx, cancel := context.WithTimeout(ctx, 110*time.Second)
	defer cancel()
	var metrics *observability.Metrics
	if os.Getenv("TASKMESH_STAGE11_WP2_MODEL_A_METRICS") == "1" {
		metrics = observability.New()
		ctx = observability.WithMetrics(ctx, metrics)
	}
	cfg.MaxOpen, cfg.MaxIdle = 4, 4
	generator, err := mysql.Open(ctx, cfg)
	requireOK(t, err)
	defer generator.Close()
	cfg.MaxOpen, cfg.MaxIdle = 2, 2
	dispatchDB, err := mysql.Open(ctx, cfg)
	requireOK(t, err)
	defer dispatchDB.Close()
	defer metrics.TrackPool("generation", generator)()
	defer metrics.TrackPool("dispatcher", dispatchDB)()
	if metrics != nil {
		defer func() {
			response := httptest.NewRecorder()
			metrics.Handler().ServeHTTP(response, httptest.NewRequest("GET", "/metrics", nil))
			requireOK(t, os.WriteFile(filepath.Join(os.Getenv("TASKMESH_DISPATCH_EVIDENCE"), "model-a-runtime.metrics"), response.Body.Bytes(), 0600))
		}()
	}
	rounds := []struct {
		name                 string
		count, budget, batch int
		overlap              bool
		coalesce             time.Duration
	}{
		{"small", 1000, 256, 64, false, 0}, {"e0", 10000, 256, 64, false, 0},
		{"e1", 10000, 256, 64, false, 2 * time.Millisecond}, {"e2", 10000, 512, 128, false, 2 * time.Millisecond},
		{"e3", 10000, 512, 128, true, 2 * time.Millisecond}, {"capacity", 105000, 512, 128, true, 2 * time.Millisecond},
	}
	stage5 := os.Getenv("TASKMESH_STAGE5_E2E") == "1"
	if os.Getenv("TASKMESH_WP3_REPEAT") == "1" {
		c := rounds[len(rounds)-1]
		c.name = "capacity-a"
		b := c
		b.name = "capacity-b"
		rounds = append(rounds[:0], c, b)
	}
	if stage5 && os.Getenv("TASKMESH_WP3_REPEAT") != "1" {
		rounds = append(rounds[:0], rounds[0], rounds[4], rounds[5])
		rounds[0].budget, rounds[0].batch, rounds[0].overlap, rounds[0].coalesce = 512, 128, true, 2*time.Millisecond
	}
	for _, c := range rounds {
		t.Run(c.name, func(t *testing.T) {
			roundCtx, stop := context.WithCancel(ctx)
			defer stop()
			plans := make([]generation.Plan, 16)
			queues := map[string]int{}
			receivers := map[string]*stage5Receiver{}
			for i := range plans {
				n := c.count / 16
				if i < c.count%16 {
					n++
				}
				route := fmt.Sprintf("wp3-%s-%02d", c.name, i)
				queue, err := broker.Declare(ch, route)
				requireOK(t, err)
				queues[queue] = n
				if stage5 {
					receivers[route] = startStage5Receiver(t, roundCtx, route, n)
				}
				_, err = db.ExecContext(ctx, "INSERT INTO executor_nodes VALUES (?,1,UTC_TIMESTAMP(6)+INTERVAL 1 HOUR,'INDEPENDENT')", route)
				requireOK(t, err)
				plans[i] = generation.Plan{ExecutorID: route, Items: make([]string, n)}
				for j := range n {
					plans[i].Items[j] = fmt.Sprintf("wp3:model-a:%02d:%06d", i, j)
				}
			}
			p := newRealPool(t, roundCtx, 256)
			waitFor(t, ctx, func() bool { return p.Status().Slots[0].Ready })
			before := lockMetrics(t, ctx, db)
			poolBefore := dispatchDB.Stats()
			generationDone := make(chan struct{})
			dc := DefaultDispatchConfig(c.name)
			dc.Budget, dc.SettlementBatch, dc.StopWhenIdle, dc.ClaimCoalesce = c.budget, c.batch, true, c.coalesce
			dc.InputDone = generationDone
			d, err := NewDispatcher(New(dispatchDB), p, dc)
			requireOK(t, err)
			type result struct {
				stats      DispatchStats
				err        error
				start, end time.Time
			}
			done := make(chan result, 1)
			run := func() {
				start := time.Now()
				s, e := d.Run(roundCtx)
				done <- result{s, e, start, time.Now()}
			}
			service := generation.New(generator)
			ids := make([]int64, len(plans))
			var genTime time.Duration
			start := time.Now()
			if c.overlap {
				go run()
			}
			for i, plan := range plans {
				job, err := service.Accept(ctx, "wp3-capacity", plan.ExecutorID, plan)
				requireOK(t, err)
				ids[i] = job
				requireOK(t, service.Initialize(ctx, job, plan, 500))
				_, err = service.GenerateJob(ctx, db, job, generation.PipelineOptions{Workers: 4, QueueCapacity: 4, Lease: 30 * time.Second})
				requireOK(t, err)
			}
			genTime = time.Since(start)
			close(generationDone)
			if !c.overlap {
				run()
			}
			var dispatched result
			select {
			case dispatched = <-done:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			requireOK(t, dispatched.err)
			st := dispatched.stats
			if st.Claimed != c.count || st.Submitted != c.count || st.Routed != c.count || st.Published != c.count || st.Active != 0 || st.HandedOff != 0 || len(st.Outcomes) != 1 || p.Status().InFlight != 0 {
				t.Fatal(st, p.Status())
			}
			var published int
			requireOK(t, db.QueryRowContext(ctx, `SELECT COUNT(*) FROM outbox_events o JOIN execution_attempts a ON a.id=o.attempt_id JOIN execution_units u ON u.id=a.execution_unit_id WHERE u.job_id BETWEEN ? AND ? AND o.status='PUBLISHED'`, ids[0], ids[len(ids)-1]).Scan(&published))
			if stage5 {
				for _, r := range receivers {
					r.await(t, ctx)
				}
			}
			elapsed := time.Since(start)
			if published != c.count {
				t.Fatal(published)
			}
			expected := map[string]auditMessage{}
			buckets := map[int64][]bool{}
			for i, id := range ids {
				buckets[id] = make([]bool, len(plans[i].Items))
				var count, batches int
				var snapshot string
				requireOK(t, db.QueryRowContext(ctx, "SELECT item_count,CAST(snapshot AS CHAR) FROM manifests WHERE job_id=?", id).Scan(&count, &snapshot))
				requireOK(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM job_batches WHERE job_id=? AND status='DONE'", id).Scan(&batches))
				var decoded generation.Plan
				requireOK(t, json.Unmarshal([]byte(snapshot), &decoded))
				if count != len(plans[i].Items) || batches != (count+499)/500 || decoded.ExecutorID != plans[i].ExecutorID || len(decoded.Items) != count {
					t.Fatalf("Job/Manifest/Batch %d", id)
				}
				for n, item := range decoded.Items {
					if item != plans[i].Items[n] {
						t.Fatal(id, n)
					}
				}
			}
			rows, err := db.QueryContext(ctx, `SELECT u.job_id,u.id,u.plan_key,a.id,a.executor_id,a.executor_session_epoch,m.digest,o.message_id,o.envelope
 FROM execution_units u JOIN execution_attempts a ON a.id=u.current_attempt_id AND a.execution_unit_id=u.id
 JOIN manifests m ON m.job_id=u.job_id JOIN outbox_events o ON o.attempt_id=a.id
 JOIN outbox_publish_observations x ON x.message_id=o.message_id AND x.claim_generation=o.claim_generation
 WHERE u.job_id BETWEEN ? AND ? AND o.status='PUBLISHED' AND x.outcome='ROUTED' AND x.decision='UPDATED'`, ids[0], ids[len(ids)-1])
			requireOK(t, err)
			defer rows.Close()
			bytesMin, bytesMax := 100000, 0
			for rows.Next() {
				var j, u, a, epoch int64
				var key int
				var target, digest, id string
				var body []byte
				requireOK(t, rows.Scan(&j, &u, &key, &a, &target, &epoch, &digest, &id, &body))
				var e generation.Envelope
				requireOK(t, json.Unmarshal(body, &e))
				seen := buckets[j]
				if key < 0 || key >= len(seen) || seen[key] || e != (generation.Envelope{Version: 1, Kind: "EXECUTE", MessageID: fmt.Sprintf("execute-%d", a), UnitID: u, AttemptID: a, ExecutorID: target, Epoch: epoch, ManifestID: j, Digest: digest, PlanKey: key}) || id != e.MessageID || epoch != 1 {
					t.Fatalf("正式信封关联错误 %d %d %s", j, key, id)
				}
				seen[key] = true
				if _, exists := expected[id]; exists {
					t.Fatal(id)
				}
				expected[id] = auditMessage{target, body}
				bytesMin = min(bytesMin, len(body))
				bytesMax = max(bytesMax, len(body))
			}
			requireOK(t, rows.Err())
			requireOK(t, rows.Close())
			var units, attempts, outboxes, live int
			requireOK(t, db.QueryRowContext(ctx, `SELECT COUNT(DISTINCT u.id),COUNT(DISTINCT a.id),COUNT(o.message_id),SUM(o.status IN ('PENDING','CLAIMED')) FROM execution_units u JOIN execution_attempts a ON a.execution_unit_id=u.id JOIN outbox_events o ON o.attempt_id=a.id WHERE u.job_id BETWEEN ? AND ?`, ids[0], ids[len(ids)-1]).Scan(&units, &attempts, &outboxes, &live))
			if len(expected) != c.count || units != c.count || attempts != c.count || outboxes != c.count || live != 0 {
				t.Fatal(len(expected), units, attempts, outboxes, live)
			}
			var consumerEvidence any
			var brokerVerify time.Duration
			if stage5 {
				for _, r := range receivers {
					r.drain(t, ctx)
				}
				verifyStart := time.Now()
				empty := make(map[string]int, len(queues))
				for q := range queues {
					empty[q] = 0
				}
				facts := waitStage5Queues(t, ctx, empty, 0)
				brokerVerify = time.Since(verifyStart)
				consumerEvidence = auditStage5Receivers(t, ctx, receivers, expected, facts)
			} else {
				auditQueues(t, ctx, ch, queues, expected)
			}
			after := dispatchDB.Stats()
			v := map[string]any{"count": c.count, "jobs": ids, "wall_seconds": elapsed.Seconds(), "rate": float64(published) / elapsed.Seconds(),
				"generation_seconds": genTime.Seconds(), "dispatch_seconds": dispatched.end.Sub(dispatched.start).Seconds(),
				"started": start.UTC(), "generation_end": start.Add(genTime).UTC(), "dispatch_start": dispatched.start.UTC(), "dispatch_end": dispatched.end.UTC(),
				"dispatcher": st, "mq": p.Status(), "queues": queues, "budget": c.budget, "batch": c.batch, "overlap": c.overlap,
				"lock_before": before, "lock_after": lockMetrics(t, ctx, db), "wait_count": after.WaitCount - poolBefore.WaitCount,
				"wait_ns": after.WaitDuration - poolBefore.WaitDuration, "units": units, "attempts": attempts, "outboxes": outboxes,
				"stage5": stage5, "consumers": consumerEvidence, "broker_verify_seconds": brokerVerify.Seconds(), "published": published, "consumed": published, "residual": live, "bytes_min": bytesMin, "bytes_max": bytesMax}
			writeWP3(t, c.name, v)
			t.Logf("%s %d 全量完成，%.1f/s，%s", c.name, published, float64(published)/elapsed.Seconds(), elapsed)
		})
	}
}

func writeWP3(t *testing.T, name string, x any) {
	t.Helper()
	b, e := json.MarshalIndent(x, "", "  ")
	requireOK(t, e)
	requireOK(t, os.WriteFile(filepath.Join(os.Getenv("TASKMESH_DISPATCH_EVIDENCE"), "wp3-"+name+".json"), b, 0600))
}
