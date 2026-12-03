package session

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/controller/outbox"
	"github.com/gemhr/TaskMesh/internal/platform/mysql"
	"google.golang.org/grpc/codes"
)

func TestResultCapacity(t *testing.T) {
	_, observer, dir := real(t)
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	cfg, err := mysql.FromEnv()
	must(t, err)
	db, err := mysql.Open(ctx, cfg)
	must(t, err)
	defer db.Close()
	svc := New(db)
	endpoint := serveFixture(t, ctx, svc)
	clients := make([]pb.ExecutorControlClient, 8)
	for i := range clients {
		clients[i] = client(t, endpoint)
	}
	node := request("stage7-capacity", 1)
	active, err := clients[0].RegisterExecutor(ctx, node)
	must(t, err)
	identity := authIdentity(node, active)
	hbCtx, stopHB := context.WithCancel(ctx)
	var heartbeat sync.WaitGroup
	var renewals, renewErrors atomic.Int32
	heartbeat.Go(func() {
		timer := time.NewTicker(5 * time.Second)
		defer timer.Stop()
		for {
			select {
			case <-hbCtx.Done():
				return
			case <-timer.C:
				call, stop := context.WithTimeout(hbCtx, time.Second)
				_, err := clients[0].Heartbeat(call, heart(node, active))
				stop()
				if err == nil {
					renewals.Add(1)
				} else if hbCtx.Err() == nil {
					renewErrors.Add(1)
				}
			}
		}
	})
	const logical = 100
	peers := make([]*pb.RegisterExecutorRequest, logical)
	sessions := make([]*pb.ExecutorSession, logical)
	for i := range peers {
		peers[i] = request(fmt.Sprintf("stage7-beat-%03d", i), 1)
		sessions[i], err = clients[i%8].RegisterExecutor(ctx, peers[i])
		must(t, err)
	}
	var maxHeartMicros atomic.Int64
	heartbeat.Go(func() {
		timer := time.NewTicker(50 * time.Millisecond)
		defer timer.Stop()
		for i := 0; ; i = (i + 1) % logical {
			select {
			case <-hbCtx.Done():
				return
			case <-timer.C:
				start := time.Now()
				call, stop := context.WithTimeout(hbCtx, time.Second)
				_, err := clients[i%8].Heartbeat(call, heart(peers[i], sessions[i]))
				stop()
				lat := time.Since(start).Microseconds()
				for peak := maxHeartMicros.Load(); lat > peak && !maxHeartMicros.CompareAndSwap(peak, lat); peak = maxHeartMicros.Load() {
				}
				if err == nil {
					renewals.Add(1)
				} else if hbCtx.Err() == nil {
					renewErrors.Add(1)
				}
			}
		}
	})
	defer func() { stopHB(); heartbeat.Wait() }()
	var journalSeq int64
	run := func(label string, n, jobs, workers int) {
		prepStart := time.Now()
		for i := range jobs {
			planCommands(t, ctx, observer, node.ExecutorId, fmt.Sprintf("%s-%d", label, i), n/jobs)
		}
		claims := make([]outbox.Claim, 0, n)
		for len(claims) < n {
			batch, _, err := outbox.New(observer).ClaimBatch(ctx, label, min(n-len(claims), 500), 3*time.Minute)
			must(t, err)
			if len(batch) == 0 {
				t.Fatal(label, len(claims))
			}
			claims = append(claims, batch...)
		}
		requests := make([]*pb.ReportExecutionRequest, n)
		prepared := controlLoadWith(t, ctx, observer, n, 0, workers, 3*time.Second, func(ctx context.Context, i, w int) error {
			var err error
			requests[i], err = prepareReport(ctx, clients[w], identity, claims[i], journalSeq+int64(i)+1)
			return err
		})
		if prepared.Success != n {
			t.Fatal(prepared)
		}
		journalSeq += int64(n)
		prepSeconds := time.Since(prepStart).Seconds()
		before := renewals.Load()
		poolDone := samplePool(db)
		var replay, conflicts atomic.Int64
		round := controlLoadWith(t, ctx, observer, n, 0, workers, 3*time.Second, func(ctx context.Context, i, w int) error {
			response, err := clients[w].ReportExecution(ctx, requests[i])
			if err == nil && response.GetReplayed() {
				replay.Add(1)
			}
			return err
		})
		pool := poolDone()
		const replays = 40
		retry := controlLoadWith(t, ctx, observer, replays, 0, workers, 3*time.Second, func(ctx context.Context, i, w int) error {
			response, err := clients[w].ReportExecution(ctx, requests[i])
			if err == nil && response.GetReplayed() {
				replay.Add(1)
			}
			return err
		})
		conflict := resubmit(t, requests[0], func(x *pb.ExecutionReport) { x.StartedUs-- })
		_, err := clients[0].ReportExecution(ctx, conflict)
		expectControl(t, err, codes.AlreadyExists)
		conflicts.Add(1)
		var total, attempts, units int64
		must(t, observer.QueryRowContext(ctx, `SELECT COUNT(*),SUM(a.status='FINISHED'),SUM(u.status='RUNNING' AND u.current_attempt_id=a.id)
    FROM execution_reports r JOIN execution_attempts a ON a.id=r.attempt_id JOIN execution_units u ON u.id=a.execution_unit_id`).Scan(&total, &attempts, &units))
		if total != journalSeq || attempts != total || units != total || round.Success != n || retry.Success != replays || replay.Load() != replays || renewErrors.Load() != 0 {
			t.Fatal(total, attempts, units, round, retry, replay.Load(), renewErrors.Load())
		}
		evidence(t, dir, label, map[string]any{"jobs": jobs, "unique": n, "total": total, "workers": workers, "grpc_connections": 8,
			"prep_seconds": prepSeconds, "settlement": round, "replay": retry, "replay_count": replay.Load(), "conflicts": conflicts.Load(), "pool": pool,
			"heartbeats_during_settlement_and_replay": renewals.Load() - before, "heartbeat_errors": renewErrors.Load(), "historical_reports": 0, "logical_background_executors": logical, "max_heartbeat_us_since_setup": maxHeartMicros.Load()})
	}
	run("hot-job-1000", 1000, 1, 4)
	run("multi-job-10000", 10000, 10, 6)
	var expired int
	must(t, observer.QueryRowContext(ctx, "SELECT COUNT(*) FROM executor_nodes WHERE id LIKE 'stage7-beat-%' AND lease_until<=UTC_TIMESTAMP(6)").Scan(&expired))
	if expired != 0 {
		t.Fatal("expired background sessions", expired)
	}
	evidence(t, dir, "heartbeat", map[string]any{"logical_nodes": logical, "target_node": node.ExecutorId, "expired": expired,
		"success": renewals.Load(), "errors": renewErrors.Load(), "max_us": maxHeartMicros.Load()})
}
