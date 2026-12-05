package session

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/controller/aggregation"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestStage10LeaseReceiptRespectsBudget(t *testing.T) {
	ctx, db, dir := real(t)
	r := request("wp3-session-receipt", 1)
	service := New(db)
	session, err := service.RegisterExecutor(ctx, r)
	must(t, err)
	if session.LeaseRemainingMs < 1 || session.LeaseRemainingMs > 15000 {
		t.Fatal(session)
	}
	tx, err := db.BeginTx(ctx, nil)
	must(t, err)
	defer tx.Rollback()
	// 将两条语句之间时钟回拨可造成的预算上浮隔离为同一行的可复现输入。
	_, err = tx.ExecContext(ctx, "UPDATE executor_nodes SET lease_until=TIMESTAMPADD(SECOND,20,UTC_TIMESTAMP(6)) WHERE id=?", r.ExecutorId)
	must(t, err)
	capped, err := readLease(ctx, tx, r.ExecutorId, r.VolumeId, r.InstanceId, session.SessionEpoch)
	must(t, err)
	var actual int64
	must(t, tx.QueryRowContext(ctx, "SELECT TIMESTAMPDIFF(MICROSECOND,UTC_TIMESTAMP(6),lease_until) DIV 1000 FROM executor_nodes WHERE id=?", r.ExecutorId).Scan(&actual))
	if actual <= 15000 || capped.LeaseRemainingMs != 15000 || capped.SessionEpoch != session.SessionEpoch {
		t.Fatal(actual, capped)
	}
	// 截断只影响回执，不缩短中心持久化期限。较短的正预算也必须原样保留。
	_, err = tx.ExecContext(ctx, "UPDATE executor_nodes SET lease_until=TIMESTAMPADD(SECOND,3,UTC_TIMESTAMP(6)) WHERE id=?", r.ExecutorId)
	must(t, err)
	short, err := readLease(ctx, tx, r.ExecutorId, r.VolumeId, r.InstanceId, session.SessionEpoch)
	must(t, err)
	if short.LeaseRemainingMs < 2000 || short.LeaseRemainingMs > 3000 || short.SessionEpoch != session.SessionEpoch {
		t.Fatal(short)
	}
	_, err = tx.ExecContext(ctx, "UPDATE executor_nodes SET lease_until=TIMESTAMPADD(MICROSECOND,999,UTC_TIMESTAMP(6)) WHERE id=?", r.ExecutorId)
	must(t, err)
	_, err = readLease(ctx, tx, r.ExecutorId, r.VolumeId, r.InstanceId, session.SessionEpoch)
	expectControl(t, err, codes.FailedPrecondition)
	_, err = tx.ExecContext(ctx, "UPDATE executor_nodes SET lease_until=TIMESTAMPADD(SECOND,-1,UTC_TIMESTAMP(6)) WHERE id=?", r.ExecutorId)
	must(t, err)
	_, err = readLease(ctx, tx, r.ExecutorId, r.VolumeId, r.InstanceId, session.SessionEpoch)
	expectControl(t, err, codes.FailedPrecondition)
	evidence(t, dir, "session-receipt-budget", map[string]int64{"raw_remaining_ms": actual,
		"capped_remaining_ms": capped.LeaseRemainingMs, "short_remaining_ms": short.LeaseRemainingMs, "epoch": capped.SessionEpoch})
}

func wp3SoakDuration(t *testing.T) time.Duration {
	s := os.Getenv("TASKMESH_STAGE10_SOAK_MINUTES")
	if s == "" {
		return 0
	}
	m, err := strconv.Atoi(s)
	if err != nil || m < 0 || m > 240 {
		t.Fatal("无效的长跑分钟数", s)
	}
	return time.Duration(m) * time.Minute
}

type wp3Renewal struct {
	Due, Confirmed, Drained, NotDue, Crossed int
	LatestSafeMS                             int64
	Failure                                  string
}

type wp3Heart struct {
	Executor                              string
	Offered, Original, Confirmed, Retries int
	UniqueConfirmed, CarryInConfirmed     int
	InvalidSuccessfulRPC                  int
	LongestFailures                       int
	MaxGapMS, AtMaxGapUS, LastSafeMS      int64
	MinLiveSafeMS, RemainingAtSampleMS    int64
	Reasons                               map[string]int
	LocalCancellation                     string
}

type wp3Session struct {
	mu       sync.Mutex
	ctx      context.Context
	cancel   context.CancelCauseFunc
	timer    *time.Timer
	deadline time.Time
	last     time.Time
	read     pb.ExecutorControlClient
	r        *pb.HeartbeatRequest
	req      *pb.RegisterExecutorRequest
	stats    wp3Heart
	failures int
}

type wp4HeartbeatClient struct {
	pb.ExecutorControlClient
	heartbeat func() (*pb.ExecutorSession, error)
}

func (c wp4HeartbeatClient) Heartbeat(context.Context, *pb.HeartbeatRequest, ...grpc.CallOption) (*pb.ExecutorSession, error) {
	return c.heartbeat()
}

func TestStage10HeartbeatWindowAttribution(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reg := request("stage10-heart-boundary", 1)
		ack := &pb.ExecutorSession{ExecutorId: reg.ExecutorId, VolumeId: reg.VolumeId,
			InstanceId: reg.InstanceId, SessionEpoch: 1, LeaseRemainingMs: 15000}
		var node wp3Session
		node.start(t.Context(), reg, ack, time.Now())
		defer node.cancel(nil)
		measure, finished, observed := make(chan struct{}), make(chan struct{}), make(chan struct{})
		var warm, stats fleetSamples
		calls := 0
		client := wp4HeartbeatClient{heartbeat: func() (*pb.ExecutorSession, error) {
			calls++
			observed <- struct{}{}
			if calls == 1 {
				return nil, status.Error(codes.ResourceExhausted, "warmup rejection")
			}
			return ack, nil
		}}
		go node.heartbeat(client, measure, finished, &warm, &stats)
		<-observed
		synctest.Wait()
		close(measure)
		<-observed
		synctest.Wait()
		<-observed
		synctest.Wait()
		node.mu.Lock()
		record := node.stats
		node.mu.Unlock()
		if record.Offered != 2 || record.Original != 1 || record.Retries != 1 ||
			record.Confirmed != 2 || record.UniqueConfirmed != 1 || record.CarryInConfirmed != 1 {
			t.Fatal(record)
		}
	})
}

func (s *wp3Session) start(parent context.Context, r *pb.RegisterExecutorRequest, ack *pb.ExecutorSession, sent time.Time) {
	s.ctx, s.cancel = context.WithCancelCause(parent)
	s.req, s.r = r, heart(r, ack)
	s.stats.Executor = r.ExecutorId
	s.stats.Reasons = map[string]int{}
	s.stats.MinLiveSafeMS = 15000
	s.last = time.Now()
	s.deadline = sent.Add(time.Duration(ack.LeaseRemainingMs) * time.Millisecond)
	s.timer = time.AfterFunc(time.Until(s.deadline), func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.ctx.Err() == nil && !time.Now().Before(s.deadline) {
			s.cancel(errors.New("会话确认期限到期"))
		}
	})
}

func (s *wp3Session) useClient(c pb.ExecutorControlClient) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.read = c
}

func (s *wp3Session) heartbeat(c pb.ExecutorControlClient, measure, finished <-chan struct{}, warm, stats *fleetSamples) {
	defer s.timer.Stop()
	delay, retry := 5*time.Second, false
	originalMeasured := false
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-time.After(jitterFleet(delay)):
		}
		s.mu.Lock()
		rpc := s.read
		s.mu.Unlock()
		if rpc == nil {
			rpc = c
		}
		sent := time.Now()
		call, cancel := context.WithTimeout(s.ctx, time.Second)
		ack, err := rpc.Heartbeat(call, s.r)
		cancel()
		if s.ctx.Err() != nil {
			return
		}
		now := time.Now()
		measured := false
		select {
		case <-measure:
			select {
			case <-finished:
			default:
				stats.save(err, sent, retry)
				measured = true
			}
		default:
			warm.save(err, sent, retry)
		}

		s.mu.Lock()
		if !retry {
			originalMeasured = measured
		}
		if measured {
			s.stats.MinLiveSafeMS = min(s.stats.MinLiveSafeMS, s.deadline.Sub(now).Milliseconds())
			s.stats.Offered++
			if retry {
				s.stats.Retries++
			} else {
				s.stats.Original++
			}
			if err == nil {
				s.stats.Confirmed++
				gap := now.Sub(s.last).Milliseconds()
				if gap > s.stats.MaxGapMS {
					s.stats.MaxGapMS, s.stats.AtMaxGapUS = gap, now.UnixMicro()
				}
			} else {
				s.stats.Reasons[wp3Error(err)]++
			}
		}
		delay, retry = 5*time.Second, false
		switch status.Code(err) {
		case codes.OK:
			deadline := sent.Add(time.Duration(ack.GetLeaseRemainingMs()) * time.Millisecond)
			if !now.Before(deadline) || !now.Before(s.deadline) || ack.GetSessionEpoch() != s.r.SessionEpoch ||
				ack.GetExecutorId() != s.req.ExecutorId || ack.GetInstanceId() != s.req.InstanceId ||
				ack.GetVolumeId() != s.req.VolumeId || ack.GetLeaseRemainingMs() > 15000 {
				if measured {
					s.stats.InvalidSuccessfulRPC++
				}
				s.cancel(fmt.Errorf("会话确认无效: remaining_ms=%d rpc_ms=%d previous_ms=%d epoch_match=%t identity_match=%t",
					ack.GetLeaseRemainingMs(), now.Sub(sent).Milliseconds(), s.deadline.Sub(now).Milliseconds(),
					ack.GetSessionEpoch() == s.r.SessionEpoch,
					ack.GetExecutorId() == s.req.ExecutorId && ack.GetInstanceId() == s.req.InstanceId && ack.GetVolumeId() == s.req.VolumeId))
			} else {
				if measured {
					if originalMeasured {
						s.stats.UniqueConfirmed++
					} else {
						s.stats.CarryInConfirmed++
					}
				}
				s.failures = 0
				s.last, s.deadline = now, deadline
				s.stats.LastSafeMS = deadline.Sub(now).Milliseconds()
				s.timer.Reset(time.Until(deadline))
			}
		case codes.ResourceExhausted, codes.Unavailable, codes.DeadlineExceeded:
			delay, retry = time.Second, true
			s.failures++
			if measured {
				s.stats.LongestFailures = max(s.stats.LongestFailures, s.failures)
			}
		default:
			s.cancel(err)
		}
		s.mu.Unlock()
	}
}

func wp3Error(err error) string {
	msg := status.Convert(err).Message()
	if status.Code(err) == codes.ResourceExhausted {
		if strings.Contains(msg, "timed out") {
			return "lease-queue-timeout"
		}
		return "queue-or-global"
	}
	if status.Code(err) == codes.Unavailable && strings.Contains(msg, "database") {
		return "mysql-unavailable"
	}
	return status.Code(err).String()
}

func wp3Identities(nodes []wp3Session) []wp3Heart {
	out := make([]wp3Heart, len(nodes))
	for i := range nodes {
		s := &nodes[i]
		s.mu.Lock()
		out[i] = s.stats
		if !s.deadline.IsZero() {
			out[i].RemainingAtSampleMS = time.Until(s.deadline).Milliseconds()
		}
		out[i].Reasons = make(map[string]int, len(s.stats.Reasons))
		for key, count := range s.stats.Reasons {
			out[i].Reasons[key] = count
		}
		if s.ctx != nil && s.ctx.Err() != nil && !errors.Is(context.Cause(s.ctx), context.Canceled) {
			out[i].LocalCancellation = context.Cause(s.ctx).Error()
		}
		s.mu.Unlock()
	}
	return out
}

func wp3Lost(nodes []wp3Session) int {
	n := 0
	for _, p := range wp3Identities(nodes) {
		if p.LocalCancellation != "" {
			n++
		}
	}
	return n
}

func wp3CenterSessions(t *testing.T, ctx context.Context, db *sql.DB, dir string, expected int) {
	rows, err := db.QueryContext(ctx, `SELECT id,session_epoch,TIMESTAMPDIFF(MICROSECOND,UTC_TIMESTAMP(6),lease_until) DIV 1000
 FROM executor_nodes WHERE id LIKE 'wp4-active-%' AND id <> 'wp4-active-extra' ORDER BY id`)
	must(t, err)
	defer rows.Close()
	type state struct {
		Executor           string
		Epoch, RemainingMS int64
	}
	var states []state
	for rows.Next() {
		var v state
		must(t, rows.Scan(&v.Executor, &v.Epoch, &v.RemainingMS))
		states = append(states, v)
	}
	must(t, rows.Err())
	evidence(t, dir, "session-center-identities", states)
	if len(states) != expected {
		t.Fatal(len(states), expected)
	}
}

func wp3RPC(s *fleetSamples) [3]int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return [3]int{s.Attempts, s.OK, s.RetryOffered}
}

func wp3LatencyWindow(s *fleetSamples, offsets *[2]int) [2][3]int64 {
	s.mu.Lock()
	ok := append([]int64(nil), s.SuccessLat[offsets[0]:]...)
	failed := append([]int64(nil), s.FailedLat[offsets[1]:]...)
	*offsets = [2]int{len(s.SuccessLat), len(s.FailedLat)}
	s.mu.Unlock()
	return [2][3]int64{fleetQuantiles(ok), fleetQuantiles(failed)}
}

func wp3Observe(t *testing.T, ctx context.Context, dir string, db, lease *sql.DB, nodes []wp3Session, heart, control, renewal *fleetSamples, start time.Time) func() {
	f, err := os.Create(filepath.Join(dir, "windows.jsonl"))
	must(t, err)
	tick := time.NewTicker(15 * time.Second)
	done, join := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(join)
		defer tick.Stop()
		defer f.Close()
		enc := json.NewEncoder(f)
		var offsets [3][2]int
		sample := func(phase string) {
			var m runtime.MemStats
			runtime.ReadMemStats(&m)
			var maxGap, minRemaining int64 = 0, 15000
			lost := map[string]string{}
			for _, node := range wp3Identities(nodes) {
				if node.LocalCancellation != "" {
					lost[node.Executor] = node.LocalCancellation
				}
				maxGap = max(maxGap, node.MaxGapMS)
				minRemaining = min(minRemaining, node.RemainingAtSampleMS)
			}
			stats := map[string]int64{}
			var backlog int
			var minResourceMS sql.NullInt64
			call, cancel := context.WithTimeout(ctx, 700*time.Millisecond)
			rows, err := db.QueryContext(call, `SHOW GLOBAL STATUS WHERE Variable_name IN
 ('Connections','Threads_connected','Threads_running','Aborted_connects','Innodb_row_lock_waits','Innodb_row_lock_time')`)
			if err == nil {
				for rows.Next() {
					var k string
					var v int64
					if rows.Scan(&k, &v) == nil {
						stats[k] = v
					}
				}
				rows.Close()
				_ = db.QueryRowContext(call, "SELECT COUNT(*) FROM outbox_events WHERE status IN ('PENDING','CLAIMED')").Scan(&backlog)
				_ = db.QueryRowContext(call, "SELECT MIN(TIMESTAMPDIFF(MICROSECOND,UTC_TIMESTAMP(6),lease_until)) DIV 1000 FROM environment_resources WHERE state='OCCUPIED'").Scan(&minResourceMS)
			}
			cancel()
			if err := enc.Encode(map[string]any{"phase": phase, "unix_us": time.Now().UnixMicro(), "elapsed_s": time.Since(start).Seconds(),
				"heart_offered_ok_retry": wp3RPC(heart), "control_offered_ok_retry": wp3RPC(control), "renew_offered_ok_retry": wp3RPC(renewal),
				"max_heartbeat_gap_ms": maxGap, "min_live_session_ms": minRemaining, "local_session_losses": lost, "heap": m.HeapAlloc, "gc": m.NumGC,
				"goroutines": runtime.NumGoroutine(), "main_pool": db.Stats(), "lease_pool": lease.Stats(), "mysql": stats, "outbox_pending": backlog,
				"min_mysql_resource_ms": minResourceMS, "heart_window_p50_p95_p99_us": wp3LatencyWindow(heart, &offsets[0]),
				"control_window_p50_p95_p99_us": wp3LatencyWindow(control, &offsets[1]), "renew_window_p50_p95_p99_us": wp3LatencyWindow(renewal, &offsets[2])}); err != nil {
				t.Error(err)
			}
		}
		sample("start")
		for {
			select {
			case <-done:
				sample("drained")
				return
			case <-tick.C:
				sample("window")
			}
		}
	}()
	return sync.OnceFunc(func() { close(done); <-join })
}

func wp3Settle(t *testing.T, ctx context.Context, db *sql.DB, svc *Service, clients []pb.ExecutorControlClient, dir string, job int64, envs []int64, keys []*pb.ResourceAccessRequest, reports []*pb.ReportExecutionRequest) {
	start := time.Now()
	var resultStats, safetyStats fleetSamples
	sequenceFan(t, len(keys), 2, func(i int) {
		key := keys[i]
		r := caseReport(t, reports[i], []string{"PASS"}, "")
		c := clients[i%len(clients)]
		must(t, mixedTry(ctx, &resultStats, func(call context.Context) error { _, err := c.ReportExecution(call, r); return err }))
		must(t, mixedTry(ctx, &safetyStats, func(call context.Context) error {
			_, err := c.ReportStopEvidence(call, safetyRequest(t, key.Session, safetyFact(r.Report)))
			return err
		}))
		if os.Getenv("TASKMESH_STAGE10_DEPLOYMENT") != "1" {
			must(t, svc.settleControlledResource(ctx, job, envs[i], key.ResourceId))
		}
	})
	if os.Getenv("TASKMESH_STAGE10_DEPLOYMENT") == "1" {
		wait(t, ctx, 2*time.Minute, func() bool {
			var count int
			return db.QueryRowContext(ctx, `SELECT COUNT(*) FROM resource_safety_settlements s JOIN execution_attempts a ON a.id=s.attempt_id JOIN execution_units u ON u.id=a.execution_unit_id WHERE u.job_id=?`, job).Scan(&count) == nil && count == len(keys)
		})
	}
	must(t, aggregation.FinalizeJob(ctx, db, job))
	p, err := aggregation.New(db).Progress(ctx, job)
	must(t, err)
	var released int
	must(t, db.QueryRowContext(ctx, `SELECT COUNT(*) FROM execution_units u JOIN execution_attempts a ON a.id=u.current_attempt_id
 JOIN resource_safety_settlements s ON s.attempt_id=a.id JOIN environment_resources r ON r.id=s.resource_id
 JOIN controlled_resource_operations o ON o.attempt_id=a.id
 WHERE u.job_id=? AND o.cleaned_at IS NOT NULL AND r.state='AVAILABLE' AND r.environment_run_id IS NULL`, job).Scan(&released))
	evidence(t, dir, "soak-drain", map[string]any{"seconds": time.Since(start).Seconds(), "released_with_proof": released,
		"synthetic_linux_evidence": true, "result_rpc": resultStats.record(), "safety_rpc": safetyStats.record(), "status": p.Status})
	if released != len(keys) || p.Status != "COMPLETED" {
		t.Fatal(released, p.Status)
	}
}
