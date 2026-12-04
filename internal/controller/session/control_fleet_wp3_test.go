package session

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/controller/aggregation"
	"github.com/gemhr/TaskMesh/internal/controller/generation"
	"github.com/gemhr/TaskMesh/internal/controller/jobstop"
	"github.com/gemhr/TaskMesh/internal/controller/outbox"
	"github.com/gemhr/TaskMesh/internal/controller/scheduler"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type fleetSamples struct {
	mu                         sync.Mutex
	OK, Attempts, RetryOffered int
	RC                         map[string]int
	Lat, SuccessLat, FailedLat []int64
}

func (s *fleetSamples) save(err error, start time.Time, retry bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.Attempts++
	if retry {
		s.RetryOffered++
	}
	elapsed := time.Since(start).Microseconds()
	s.Lat = append(s.Lat, elapsed)
	if err == nil {
		s.OK++
		s.SuccessLat = append(s.SuccessLat, elapsed)
		return
	}
	s.FailedLat = append(s.FailedLat, elapsed)
	if s.RC == nil {
		s.RC = map[string]int{}
	}
	s.RC[status.Code(err).String()]++
}

func (s *fleetSamples) record() map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	return map[string]any{"offered": s.Attempts, "completed": s.OK, "codes": s.RC, "retry_offered": s.RetryOffered,
		"p50_p95_p99_us": fleetQuantiles(s.Lat), "success_p50_p95_p99_us": fleetQuantiles(s.SuccessLat),
		"failure_p50_p95_p99_us": fleetQuantiles(s.FailedLat)}
}

func fleetQuantiles(values []int64) [3]int64 {
	if len(values) == 0 {
		return [3]int64{}
	}
	slices.Sort(values)
	var result [3]int64
	for i, p := range []int{50, 95, 99} {
		result[i] = values[(len(values)*p-1)/100]
	}
	return result
}

func jitterFleet(base time.Duration) time.Duration {
	d := base / 10
	return base - d + time.Duration(rand.Int64N(2*int64(d)+1))
}

func TestControlFleetWP3(t *testing.T) { runControlFleetWP3(t, false) }

func TestEnvironmentSequenceMixed(t *testing.T) { runControlFleetWP3(t, true) }

func runControlFleetWP3(t *testing.T, resources bool) {
	ctx, db, dir := real(t)
	service := New(db)
	address := serveFixture(t, ctx, service)
	const nodes = 3000
	var clients [16]pb.ExecutorControlClient
	for i := range clients {
		clients[i] = client(t, address)
	}
	registers := make([]*pb.RegisterExecutorRequest, nodes)
	sessions := make([]*pb.ExecutorSession, nodes)
	auth := make([]*pb.SessionIdentity, nodes)
	for i := range nodes {
		registers[i] = request(fmt.Sprintf("wp3-fleet-%04d", i), 1)
	}
	reg := controlLoadWith(t, ctx, db, nodes, 0, 8, time.Second, func(call context.Context, i, k int) error {
		s, e := clients[k].RegisterExecutor(call, registers[i])
		if e == nil {
			sessions[i] = s
			auth[i] = authIdentity(registers[i], s)
		}
		return e
	})
	if reg.Success != nodes {
		t.Fatal(reg)
	}
	// 小部分节点承载真实历史、停止分页及定点目标。其余节点照正式频率发空闲请求。
	host := client(t, address)
	job := planCommands(t, ctx, db, registers[0].ExecutorId, "wp3-fleet-paged", 350)
	var target int64
	must(t, db.QueryRowContext(ctx, "SELECT current_attempt_id FROM execution_units WHERE job_id=? AND plan_key=349", job).Scan(&target))
	_, err := jobstop.New(db).Cancel(ctx, job, "fleet-paged", "dense control fixture")
	must(t, err)
	sparse := planCommands(t, ctx, db, registers[1].ExecutorId, "wp3-fleet-sparse", 350)
	_ = sparse
	workReq := request("wp3-fleet-business", 1)
	workSess, err := host.RegisterExecutor(ctx, workReq)
	must(t, err)
	keepWP3Lease(t, ctx, host, workReq, workSess)
	workID := authIdentity(workReq, workSess)
	live := planCommands(t, ctx, db, workReq.ExecutorId, "wp3-fleet-business", 60)
	reports := seedWP3Attempts(t, ctx, db, workID, live, 60, false)
	proofs := make([]*pb.StopEvidenceRequest, len(reports))
	for i, r := range reports {
		proofs[i] = safetyRequest(t, workID, safetyFact(r.Report))
	}
	fence := planCommands(t, ctx, db, workReq.ExecutorId, "wp3-fleet-fence", 1)
	// 让稀疏历史退出 Claim 候选，保留它的历史规模供控制扫描。
	_, err = db.ExecContext(ctx, "UPDATE outbox_events o JOIN execution_units u ON u.current_attempt_id=o.attempt_id SET o.next_attempt_at='9999-12-31 23:59:59.999999' WHERE u.job_id=?", sparse)
	must(t, err)
	claims, _, err := outbox.New(db).ClaimBatch(ctx, "wp3-fence", 1, time.Minute)
	must(t, err)
	if len(claims) != 1 || claims[0].ManifestID != fence {
		t.Fatal(claims)
	}
	receipt := wireReceipt(workID, claims[0], 1000000000)
	v, err := host.RecordReceipt(ctx, receipt)
	must(t, err)
	if v.Kind != pb.ReceiptDecision_REGISTERED {
		t.Fatal(v)
	}
	_, err = jobstop.New(db).Cancel(ctx, fence, "fleet-fence", "fence fixture")
	must(t, err)
	g := generation.New(db)
	var stopJobs [6]int64
	for i := range stopJobs {
		stopJobs[i], err = g.Accept(ctx, "fleet-stop", fmt.Sprint(i), generation.Plan{ExecutorID: workReq.ExecutorId, Items: []string{"allocate later"}})
		must(t, err)
	}
	normalJob := planCommands(t, ctx, db, workReq.ExecutorId, "wp3-fleet-start", 6)
	normal, _, err := outbox.New(db).ClaimBatch(ctx, "wp3-normal", 6, 2*time.Minute)
	must(t, err)
	if len(normal) != 6 {
		t.Fatal(len(normal))
	}
	for _, x := range normal {
		if x.ManifestID != normalJob {
			t.Fatal(x.ManifestID, normalJob)
		}
	}
	lifecycleCtx, halt := context.WithCancel(ctx)
	var lifecycle sync.WaitGroup
	lg := slog.New(slog.NewTextHandler(io.Discard, nil))
	lifecycle.Go(func() { jobstop.New(db).RunSweep(lifecycleCtx, lg) })
	lifecycle.Go(func() { aggregation.RunLifecycle(lifecycleCtx, db, lg) })
	defer func() { halt(); lifecycle.Wait() }()
	var resourceRun *mixedSequence
	if resources {
		resourceRun = prepareMixedSequence(t, ctx, db, auth)
		lifecycle.Go(func() { scheduler.New(db).Run(lifecycleCtx, lg) })
		lifecycle.Go(func() { service.RunResourceSettlement(lifecycleCtx, lg) })
	}
	timedSpan := 60 * time.Second
	var heartstats, controlstats, t7stats, t8stats, t10stats, prioritystats, stopstats, starters, reads fleetSamples
	poolBefore := db.Stats()
	start := time.Now()
	endFleet := start.Add(timedSpan)
	var workers sync.WaitGroup
	var resourceDone chan struct{}
	if resourceRun != nil {
		resourceDone = make(chan struct{})
		go func() { defer close(resourceDone); resourceRun.run(t, ctx, db, dir, host, start, endFleet) }()
	}
	waitUntil := func(when time.Time) bool {
		if !when.Before(endFleet) {
			return false
		}
		delay := time.Until(when)
		if delay <= 0 {
			return true
		}
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return false
		case <-timer.C:
			return true
		}
	}
	for i := range nodes {
		workers.Go(func() {
			delay := time.Duration(i) * 5 * time.Second / nodes
			retry := false
			for when := start.Add(delay); waitUntil(when); {
				at := time.Now()
				call, cancel := context.WithTimeout(ctx, time.Second)
				_, err := clients[i%len(clients)].Heartbeat(call, heart(registers[i], sessions[i]))
				cancel()
				heartstats.save(err, at, retry)
				retry = err != nil
				delay = 5 * time.Second
				if retry {
					delay = time.Second
				}
				when = time.Now().Add(jitterFleet(delay))
			}
		})
		workers.Go(func() {
			var cursor, high int64
			var burst int
			var backoff time.Duration
			for when := start.Add(time.Duration(i) * 2 * time.Second / nodes); waitUntil(when); {
				at := time.Now()
				call, cancel := context.WithTimeout(ctx, time.Second)
				req := &pb.ExecutionControlRequest{Session: auth[i], BoundedScan: true, Limit: 100, AfterAttemptId: cursor, ThroughAttemptId: high}
				if i == 0 {
					req.PriorityAttemptIds = []int64{target}
				}
				page, err := clients[i%len(clients)].GetExecutionControl(call, req)
				cancel()
				controlstats.save(err, at, backoff > 0)
				delay := 2 * time.Second
				if err != nil {
					backoff = min(5*time.Second, max(500*time.Millisecond, backoff*2))
					delay = backoff
					burst = 0
				} else {
					if i == 0 {
						var match bool
						for _, intent := range page.PriorityIntents {
							if intent.AttemptId == target {
								match = true
							}
						}
						if !match {
							prioritystats.save(status.Error(codes.DataLoss, "priority omitted"), at, false)
						} else {
							prioritystats.save(nil, at, false)
						}
					}
					backoff = 0
					cursor, high = page.NextAfterAttemptId, page.ThroughAttemptId
					if cursor == 0 {
						high = 0
						burst = 0
					} else {
						burst++
						delay = 0
						if burst == 4 {
							delay = 250 * time.Millisecond
							burst = 0
						}
					}
				}
				when = time.Now().Add(jitterFleet(delay))
			}
		})
	}
	workers.Go(func() {
		for i, r := range reports {
			if !waitUntil(start.Add(time.Duration(i) * time.Second)) {
				return
			}
			at := time.Now()
			call, cancel := context.WithTimeout(ctx, 2*time.Second)
			_, e := host.ReportExecution(call, r)
			cancel()
			t8stats.save(e, at, false)
			at = time.Now()
			call, cancel = context.WithTimeout(ctx, 2*time.Second)
			_, e = host.ReportStopEvidence(call, proofs[i])
			cancel()
			t10stats.save(e, at, false)
			at = time.Now()
			call, cancel = context.WithTimeout(ctx, time.Second)
			_, e = host.AuthorizeStart(call, &pb.AuthorizeStartRequest{Receipt: receipt, RequestId: fmt.Sprintf("%032x", receipt.AttemptId)})
			cancel()
			if status.Code(e) == codes.FailedPrecondition && status.Convert(e).Message() == "job stopped" {
				e = nil
			} else if e == nil {
				e = status.Error(codes.DataLoss, "illegal authorization")
			}
			t7stats.save(e, at, false)
			if i%10 == 0 {
				at = time.Now()
				_, e := jobstop.New(db).Cancel(ctx, stopJobs[i/10], "fleet", "concurrent stop")
				stopstats.save(e, at, false)
				at = time.Now()
				call, cancel = context.WithTimeout(ctx, 2*time.Second)
				newReport, e := prepareReport(call, host, workID, normal[i/10], 2000000000+int64(i))
				if e == nil {
					_, e = host.ReportExecution(call, newReport)
				}
				if e == nil {
					_, e = host.ReportStopEvidence(call, safetyRequest(t, workID, safetyFact(newReport.Report)))
				}
				cancel()
				starters.save(e, at, false)
				at = time.Now()
				call, cancel = context.WithTimeout(ctx, time.Second)
				_, e = aggregation.New(db).Progress(call, live)
				cancel()
				reads.save(e, at, false)
			}
		}
	})
	workers.Wait()
	var expired, epochs, illegal, proofCount, reportCount int
	must(t, db.QueryRowContext(ctx, "SELECT SUM(lease_until<=UTC_TIMESTAMP(6)), SUM(session_epoch<>1) FROM executor_nodes WHERE id LIKE 'wp3-fleet-____'").Scan(&expired, &epochs))
	must(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM execution_start_grants WHERE attempt_id=?", receipt.AttemptId).Scan(&illegal))
	must(t, db.QueryRowContext(ctx, "SELECT COUNT(e.attempt_id),COUNT(r.attempt_id) FROM execution_units u LEFT JOIN execution_safety_evidence e ON e.attempt_id=u.current_attempt_id LEFT JOIN execution_reports r ON r.attempt_id=u.current_attempt_id WHERE u.job_id=?", live).Scan(&proofCount, &reportCount))
	poolAfter := db.Stats()
	drain := time.Now()
	var drainT8, drainT10 fleetSamples
	for i, r := range reports {
		at := time.Now()
		_, e := host.ReportExecution(ctx, r)
		drainT8.save(e, at, true)
		at = time.Now()
		_, e = host.ReportStopEvidence(ctx, proofs[i])
		drainT10.save(e, at, true)
	}
	var finalReports, finalProofs int
	must(t, db.QueryRowContext(ctx, "SELECT COUNT(e.attempt_id),COUNT(r.attempt_id) FROM execution_units u LEFT JOIN execution_safety_evidence e ON e.attempt_id=u.current_attempt_id LEFT JOIN execution_reports r ON r.attempt_id=u.current_attempt_id WHERE u.job_id=?", live).Scan(&finalProofs, &finalReports))
	// 混压期间的准入拒绝不能当成 Job 停止裁决。排空后以原请求身份重试并核对无 grant。
	_, fenced := host.AuthorizeStart(ctx, &pb.AuthorizeStartRequest{Receipt: receipt, RequestId: fmt.Sprintf("%032x", receipt.AttemptId)})
	expectControl(t, fenced, codes.FailedPrecondition)
	if status.Convert(fenced).Message() != "job stopped" {
		t.Fatal(fenced)
	}
	must(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM execution_start_grants WHERE attempt_id=?", receipt.AttemptId).Scan(&illegal))
	evidence(t, dir, "fleet-3000", map[string]any{"logical_nodes": nodes, "timed_seconds": timedSpan.Seconds(), "interval_and_jitter": "control 2s and heartbeat 5s, ±10%, per node protocol loop",
		"registration": reg, "heartbeats": heartstats.record(), "control": controlstats.record(), "priority": prioritystats.record(), "t7_fenced": t7stats.record(),
		"t8": t8stats.record(), "t10": t10stats.record(), "stops": stopstats.record(), "new_normal_t7_t8_t10": starters.record(), "job_queries": reads.record(), "lease_expired": expired, "epoch_changed": epochs, "illegal_grants": illegal,
		"durable_t8": reportCount, "durable_t10": proofCount, "business_due": len(reports),
		"drain_ms": time.Since(drain).Milliseconds(), "drain_t8": drainT8.record(), "drain_t10": drainT10.record(),
		"durable_t8_after_drain": finalReports, "durable_t10_after_drain": finalProofs, "t7_after_drain": status.Convert(fenced).Message(), "connection_pool_waits": poolAfter.WaitCount - poolBefore.WaitCount,
		"connection_pool_wait_us": (poolAfter.WaitDuration - poolBefore.WaitDuration).Microseconds(), "command_message_sha256": fmt.Sprintf("%x", sha256.Sum256(claims[0].Envelope))})
	t.Logf("fleet heartbeat=%d/%d control=%d/%d T8=%d T10=%d expired=%d epochs=%d illegal=%d", heartstats.OK, heartstats.Attempts, controlstats.OK, controlstats.Attempts, reportCount, proofCount, expired, epochs, illegal)
	if finalReports != len(reports) || finalProofs != len(proofs) {
		t.Fatal(finalReports, finalProofs, drainT8.RC, drainT10.RC)
	}
	if resourceDone != nil {
		<-resourceDone
	}
	if illegal != 0 || epochs != 0 || len(prioritystats.RC) > 0 {
		t.Fatal(illegal, epochs, prioritystats.RC)
	}
}
