package executor

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/controller/generation"
	"github.com/gemhr/TaskMesh/internal/controller/outbox"
	"github.com/gemhr/TaskMesh/internal/controller/session"
	"github.com/gemhr/TaskMesh/internal/platform/control"
	"github.com/gemhr/TaskMesh/internal/platform/journal"
	"github.com/gemhr/TaskMesh/internal/platform/mysql"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestExecutionSimulationCapacity(t *testing.T) {
	dir := os.Getenv("TASKMESH_SESSION_EVIDENCE")
	if dir == "" || !strings.HasPrefix(os.Getenv("TASKMESH_SESSION_BROKER"), "tm-stage6-wp3-") {
		t.Skip("requires isolated WP3 database")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	require := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	cfg, err := mysql.FromEnv()
	require(err)
	db, err := mysql.Open(ctx, cfg)
	require(err)
	defer db.Close()
	addr := make(chan string, 1)
	serverErr := make(chan error, 1)
	go func() {
		serverErr <- control.Serve(ctx, "127.0.0.1:0", time.Second, func(s string) { addr <- s },
			func(s *grpc.Server) { pb.RegisterExecutorControlServer(s, session.New(db)) })
	}()
	var endpoint string
	select {
	case endpoint = <-addr:
	case err := <-serverErr:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	conn, err := grpc.NewClient(endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require(err)
	defer conn.Close()
	rpc := pb.NewExecutorControlClient(conn)
	const node = "wp3-simulation"
	store, err := journal.OpenReceiver(ctx, journal.Config{Path: filepath.Join(dir, "simulation.sqlite"), ExecutorID: node})
	require(err)
	defer store.Close()
	secret := sha256.Sum256([]byte(node))
	ident := &pb.SessionIdentity{ExecutorId: node, VolumeId: store.VolumeID(), InstanceId: fmt.Sprintf("%x", secret[:16]), Credential: secret[:]}
	joined, err := rpc.RegisterExecutor(ctx, &pb.RegisterExecutorRequest{ExecutorId: node, VolumeId: ident.VolumeId, InstanceId: ident.InstanceId, Credential: ident.Credential, Capabilities: "INDEPENDENT"})
	require(err)
	ident.SessionEpoch = joined.SessionEpoch
	keep, stopKeep := context.WithCancel(ctx)
	heartbeatErrors := make(chan error, 1)
	var heartbeatWorker sync.WaitGroup
	heartbeatWorker.Go(func() {
		timer := time.NewTicker(5 * time.Second)
		defer timer.Stop()
		for {
			select {
			case <-keep.Done():
				return
			case <-timer.C:
				call, stop := context.WithTimeout(keep, time.Second)
				_, err := rpc.Heartbeat(call, &pb.HeartbeatRequest{ExecutorId: node, InstanceId: ident.InstanceId, Credential: ident.Credential, SessionEpoch: ident.SessionEpoch})
				stop()
				if err != nil && keep.Err() == nil {
					heartbeatErrors <- err
					return
				}
			}
		}
	})
	defer func() { stopKeep(); heartbeatWorker.Wait() }()
	const n = 1000
	plan := generation.Plan{ExecutorID: node, Items: make([]string, n)}
	for i := range plan.Items {
		plan.Items[i] = fmt.Sprint(i)
	}
	g := generation.New(db)
	job, err := g.Accept(ctx, "wp3", "simulation", plan)
	require(err)
	require(g.Initialize(ctx, job, plan, n))
	_, err = g.GenerateJob(ctx, nil, job, generation.PipelineOptions{Workers: 2, QueueCapacity: 2, Lease: time.Minute})
	require(err)
	var manifest string
	require(db.QueryRowContext(ctx, "SELECT digest FROM manifests WHERE job_id=?", job).Scan(&manifest))
	specs := map[int]asset{}
	for i := range n {
		specs[i] = asset{TimeoutSeconds: 60}
	}
	owner := outbox.New(db)
	received := 0
	var receiptCommits int
	for received < n {
		claims, _, err := owner.ClaimBatch(ctx, "simulation", min(n-received, 500), time.Minute)
		require(err)
		if len(claims) == 0 {
			t.Fatal("missing messages", received)
		}
		for lo := 0; lo < len(claims); lo += journal.MaxBatch {
			var batch []journal.Input
			for _, x := range claims[lo:min(lo+journal.MaxBatch, len(claims))] {
				batch = append(batch, journal.Input{MessageID: x.MessageID, Body: x.Envelope})
			}
			_, stats, err := store.ReceiveBatch(ctx, ident.SessionEpoch, batch)
			require(err)
			receiptCommits += stats.Transactions
		}
		received += len(claims)
	}
	var started, active, peak atomic.Int32
	fakeRun := func(_ context.Context, _ runSpec, _, _ string, gate func(func() error) error, running func(int) error, _ func(string) error) journal.ExecutionResult {
		r := journal.ExecutionResult{Outcome: "START_FAILED", ExitCode: -1, GroupStopped: true}
		err := gate(func() error {
			started.Add(1)
			current := active.Add(1)
			for p := peak.Load(); current > p && !peak.CompareAndSwap(p, current); p = peak.Load() {
			}
			return nil
		})
		if err != nil {
			return r
		}
		defer active.Add(-1)
		if err = running(0); err != nil {
			return r
		}
		time.Sleep(time.Millisecond)
		r.Outcome = "SIMULATED"
		r.ExitCode = 0
		return r
	}
	manager := NewCommandControl(ctx, rpc, store, ident)
	work, stop := context.WithCancel(ctx)
	var workers sync.WaitGroup
	defer func() { stop(); workers.Wait() }()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	start := time.Now()
	workers.Go(func() { manager.scan(work, log) })
	workers.Go(func() {
		manager.execute(work, executionConfig{root: filepath.Join(dir, "simulation-work"), slots: 4,
			assets: map[string]map[int]asset{manifest: specs}, runner: fakeRun}, log)
	})
	var found int
	var cursor int64
	var memPeak uint64
	var goroutines int
	poolBefore := db.Stats()
	tick := time.NewTicker(25 * time.Millisecond)
	defer tick.Stop()
	for found < n {
		select {
		case <-ctx.Done():
			t.Fatal(found, ctx.Err())
		case err := <-heartbeatErrors:
			t.Fatal(err)
		case <-tick.C:
			var rss runtime.MemStats
			runtime.ReadMemStats(&rss)
			memPeak = max(memPeak, rss.HeapAlloc)
			goroutines = max(goroutines, runtime.NumGoroutine())
			rows, err := store.PendingResults(ctx, cursor, journal.MaxBatch)
			require(err)
			for _, x := range rows {
				_, raw, hash, err := store.ExecutionEvidence(ctx, x.Seq)
				require(err)
				digest := sha256.Sum256(raw)
				if string(digest[:]) != string(hash) {
					t.Fatal("invalid digest", x.Seq)
				}
				var outcome journal.ExecutionResult
				require(json.Unmarshal(raw, &outcome))
				if outcome.Outcome != "SIMULATED" {
					t.Fatal(x.Seq, outcome)
				}
				found++
			}
			// Completion order can differ from sequence order, so recount the next
			// pass once the runner has started all items and progress is complete.
			if len(rows) > 0 {
				cursor = rows[len(rows)-1].Seq
			}
			if len(rows) == 0 && found < n {
				cursor = 0
				found = 0
			}
		}
	}
	elapsed := time.Since(start)
	stop()
	workers.Wait()
	if started.Load() != n || peak.Load() > 4 || active.Load() != 0 {
		t.Fatal(started.Load(), peak.Load(), active.Load())
	}
	var centerGrants, centerReceipts int
	require(db.QueryRowContext(ctx, "SELECT COUNT(*) FROM execution_start_grants g JOIN execution_attempts a ON a.id=g.attempt_id WHERE a.executor_id=?", node).Scan(&centerGrants))
	require(db.QueryRowContext(ctx, "SELECT COUNT(*) FROM execution_receipts WHERE volume_id=?", ident.VolumeId).Scan(&centerReceipts))
	if centerGrants != n || centerReceipts != n {
		t.Fatal(centerGrants, centerReceipts)
	}
	poolAfter := db.Stats()
	data := map[string]any{"simulated": n, "external_processes": 0, "worker_slots": 4, "peak_simulator": peak.Load(), "threads_goroutines_peak": goroutines,
		"heap_sampled_peak_bytes": memPeak, "seconds": elapsed.Seconds(), "rate": float64(n) / elapsed.Seconds(), "center_grants": centerGrants,
		"center_receipts": centerReceipts, "sqlite_receive_transactions": receiptCommits, "sqlite_lifecycle_writes_expected": n * 5,
		"pool_wait_count": poolAfter.WaitCount - poolBefore.WaitCount}
	raw, err := json.MarshalIndent(data, "", "  ")
	require(err)
	require(os.WriteFile(filepath.Join(dir, "wp3-simulation.json"), raw, 0600))
	t.Log(string(raw))
}
