package session

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/controller/aggregation"
	"github.com/gemhr/TaskMesh/internal/controller/outbox"
	"github.com/gemhr/TaskMesh/internal/platform/mysql"
)

func TestAggregationMixedPressure(t *testing.T) {
	ctx, observer, dir := real(t)
	cfg, err := mysql.FromEnv()
	must(t, err)
	central, err := mysql.Open(ctx, cfg)
	must(t, err)
	defer central.Close()
	endpoint := serveFixture(t, ctx, New(central))
	clients := make([]pb.ExecutorControlClient, 8)
	for i := range clients {
		clients[i] = client(t, endpoint)
	}
	work := request("mixed-stage7", 1)
	s, err := clients[0].RegisterExecutor(ctx, work)
	must(t, err)
	identity := authIdentity(work, s)
	const n = 600
	id := planCommands(t, ctx, observer, work.ExecutorId, "m3", n)
	var claims []outbox.Claim
	for len(claims) < n {
		batch, _, err := outbox.New(observer).ClaimBatch(ctx, "m3", min(n-len(claims), 300), time.Minute)
		must(t, err)
		if len(batch) == 0 {
			t.Fatal(len(claims))
		}
		claims = append(claims, batch...)
	}
	keep, stop := context.WithCancel(ctx)
	var background sync.WaitGroup
	background.Go(func() {
		tick := time.NewTicker(4 * time.Second)
		defer tick.Stop()
		for {
			select {
			case <-keep.Done():
				return
			case <-tick.C:
				call, cancel := context.WithTimeout(keep, time.Second)
				_, _ = clients[0].Heartbeat(call, heart(work, s))
				cancel()
			}
		}
	})
	defer func() { stop(); background.Wait() }()
	const logical = 3000
	names := make([]*pb.RegisterExecutorRequest, logical)
	sessions := make([]*pb.ExecutorSession, logical)
	registration := controlLoad(t, ctx, observer, logical, 0, func(call context.Context, i, w int) error {
		names[i] = request(fmt.Sprintf("m3-node-%04d", i), 1)
		var err error
		sessions[i], err = clients[w].RegisterExecutor(call, names[i])
		return err
	})
	if registration.Success != logical {
		t.Fatal(registration)
	}
	endSampling := samplePool(central)
	var progressPeak atomic.Int64
	var progressSamples atomic.Int64
	var projectionFailures atomic.Int64
	projection := aggregation.New(observer)
	background.Go(func() {
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		for {
			select {
			case <-keep.Done():
				return
			case <-tick.C:
				started := time.Now()
				_, err := projection.Progress(keep, id)
				elapsed := time.Since(started).Microseconds()
				for p := progressPeak.Load(); elapsed > p && !progressPeak.CompareAndSwap(p, elapsed); p = progressPeak.Load() {
				}
				if err == nil {
					progressSamples.Add(1)
				} else if keep.Err() == nil {
					projectionFailures.Add(1)
				}
			}
		}
	})
	var running sync.WaitGroup
	var workRound controlRound
	running.Go(func() {
		workRound = controlLoadWith(t, ctx, observer, n, 30*time.Second, 4, 4*time.Second, func(call context.Context, i, w int) error {
			r, err := prepareReport(call, clients[w], identity, claims[i], int64(i+1))
			if err != nil {
				return err
			}
			_, err = clients[w].ReportExecution(call, r)
			return err
		})
	})
	var heartbeats []controlRound
	for range 6 {
		heartbeats = append(heartbeats, controlLoad(t, ctx, observer, logical, 5*time.Second, func(call context.Context, i, w int) error {
			_, err := clients[w].Heartbeat(call, heart(names[i], sessions[i]))
			return err
		}))
	}
	running.Wait()
	pool := endSampling()
	stop()
	background.Wait()
	p, err := projection.Progress(ctx, id)
	must(t, err)
	var expired, advanced int
	must(t, observer.QueryRowContext(ctx, `SELECT SUM(lease_until<=UTC_TIMESTAMP(6)),SUM(session_epoch<>1)
 FROM executor_nodes WHERE id LIKE 'm3-node-%'`).Scan(&expired, &advanced))
	evidence(t, dir, "m3", map[string]any{"logical_nodes": logical, "grpc_connections": 8, "heartbeat_rounds": heartbeats, "commands": workRound,
		"projection": p, "projection_samples": progressSamples.Load(), "projection_max_us": progressPeak.Load(), "projection_failures": projectionFailures.Load(),
		"expired": expired, "advanced_epochs": advanced, "pool": pool})
	if workRound.Success != n || p.SettledResults != n || expired != 0 || advanced != 0 {
		t.Fatal(workRound, p, expired, advanced)
	}
	for _, round := range heartbeats {
		if round.Success != logical {
			t.Fatal(round)
		}
	}
}
