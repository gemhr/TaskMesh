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
	"slices"
	"strings"
	"sync"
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

func TestResultReporterCapacity(t *testing.T)    { resultReporterCapacity(t, false) }
func TestResultReporterMultiVolume(t *testing.T) { resultReporterCapacity(t, true) }

func resultReporterCapacity(t *testing.T, multi bool) {
	dir := os.Getenv("TASKMESH_SESSION_EVIDENCE")
	prefix := "tm-stage7-wp2-"
	if multi {
		prefix = "tm-stage7-wp3-"
	}
	if dir == "" || !strings.HasPrefix(os.Getenv("TASKMESH_SESSION_BROKER"), prefix) {
		t.Skip("requires isolated WP2 database")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Minute)
	t.Cleanup(cancel)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	cfg, err := mysql.FromEnv()
	must(err)
	db, err := mysql.Open(ctx, cfg)
	must(err)
	t.Cleanup(func() { _ = db.Close() })
	endpoint := make(chan string, 1)
	serverErr := make(chan error, 1)
	go func() {
		serverErr <- control.Serve(ctx, "127.0.0.1:0", time.Second, func(s string) { endpoint <- s },
			func(s *grpc.Server) { pb.RegisterExecutorControlServer(s, session.New(db)) })
	}()
	var address string
	select {
	case address = <-endpoint:
	case err := <-serverErr:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	type workload struct{ n, workers int }
	matrix := []workload{{1000, 1}, {1000, 2}, {10000, 4}}
	var prepareMu sync.Mutex
	var ready [2]chan struct{}
	if multi {
		matrix = []workload{{1000, 2}, {1000, 2}}
		for i := range ready {
			ready[i] = make(chan struct{})
		}
	}
	for index, run := range matrix {
		t.Run(fmt.Sprintf("%d-w%d-v%d", run.n, run.workers, index), func(t *testing.T) {
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			var markReady func()
			if multi {
				t.Parallel()
				var once sync.Once
				markReady = func() { once.Do(func() { close(ready[index]) }) }
				defer markReady()
			}
			node := fmt.Sprintf("stage7-reporter-%d-%d", run.workers, index)
			samples := make([]int64, 0, run.n)
			var sampleMu sync.Mutex
			conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()),
				grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, reply any, c *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
					begin := time.Now()
					err := invoke(ctx, method, req, reply, c, opts...)
					if method == pb.ExecutorControl_ReportExecution_FullMethodName {
						sampleMu.Lock()
						samples = append(samples, time.Since(begin).Microseconds())
						sampleMu.Unlock()
					}
					return err
				}))
			must(err)
			defer conn.Close()
			rpc := pb.NewExecutorControlClient(conn)
			local, err := journal.OpenReceiver(ctx, journal.Config{Path: filepath.Join(dir, node+".sqlite"), ExecutorID: node})
			must(err)
			defer local.Close()
			cred := sha256.Sum256([]byte(node))
			identity := &pb.SessionIdentity{ExecutorId: node, VolumeId: local.VolumeID(), InstanceId: fmt.Sprintf("%x", cred[:16]), Credential: cred[:]}
			joined, err := rpc.RegisterExecutor(ctx, &pb.RegisterExecutorRequest{ExecutorId: node, VolumeId: identity.VolumeId, InstanceId: identity.InstanceId, Credential: identity.Credential, Capabilities: "INDEPENDENT"})
			must(err)
			identity.SessionEpoch = joined.SessionEpoch
			keep, stopKeep := context.WithCancel(ctx)
			hbdone := make(chan struct{})
			var beats, failures int
			go func() {
				defer close(hbdone)
				timer := time.NewTicker(5 * time.Second)
				defer timer.Stop()
				for {
					select {
					case <-keep.Done():
						return
					case <-timer.C:
						call, stop := context.WithTimeout(keep, time.Second)
						_, err := rpc.Heartbeat(call, &pb.HeartbeatRequest{ExecutorId: node, InstanceId: identity.InstanceId, Credential: identity.Credential, SessionEpoch: identity.SessionEpoch})
						stop()
						if err == nil {
							beats++
						} else if keep.Err() == nil {
							failures++
						}
					}
				}
			}()
			defer func() { stopKeep(); <-hbdone }()
			if multi {
				prepareMu.Lock()
			}
			locked := multi
			defer func() {
				if locked {
					prepareMu.Unlock()
				}
			}()
			startPrep := time.Now()
			plan := generation.Plan{ExecutorID: node, Items: make([]string, run.n)}
			for i := range plan.Items {
				plan.Items[i] = fmt.Sprint(i)
			}
			g := generation.New(db)
			job, err := g.Accept(ctx, "stage7-wp2", node, plan)
			must(err)
			must(g.Initialize(ctx, job, plan, 1000))
			_, err = g.GenerateJob(ctx, nil, job, generation.PipelineOptions{Workers: 2, QueueCapacity: 2, Lease: time.Minute})
			must(err)
			prepared := make([]journal.Receipt, 0, run.n)
			osb := outbox.New(db)
			for len(prepared) < run.n {
				claims, _, err := osb.ClaimBatch(ctx, node, min(500, run.n-len(prepared)), 3*time.Minute)
				must(err)
				if len(claims) == 0 {
					t.Fatal("missing prepared claims", len(prepared))
				}
				for lo := 0; lo < len(claims); lo += journal.MaxBatch {
					var batch []journal.Input
					subset := claims[lo:min(lo+journal.MaxBatch, len(claims))]
					for _, x := range subset {
						batch = append(batch, journal.Input{MessageID: x.MessageID, Body: x.Envelope})
					}
					_, _, err = local.ReceiveBatch(ctx, identity.SessionEpoch, batch)
					must(err)
					for _, x := range subset {
						entry, err := local.Lookup(ctx, x.MessageID)
						must(err)
						prepared = append(prepared, entry)
					}
				}
			}
			log := slog.New(slog.NewTextHandler(io.Discard, nil))
			manager := NewCommandControl(ctx, rpc, local, identity)
			var prepWorkers sync.WaitGroup
			in := make(chan journal.Receipt)
			errs := make(chan error, run.n)
			for range 4 {
				prepWorkers.Go(func() {
					for r := range in {
						err := manager.RegisterReceipt(ctx, r)
						if err == nil {
							r.State = "REGISTERED"
							mockRunner := func(_ context.Context, _ runSpec, _, _ string, gate func(func() error) error, running func(int) error, _ func(string) error) journal.ExecutionResult {
								if gate(func() error { return nil }) != nil || running(0) != nil {
									return journal.ExecutionResult{Outcome: "START_FAILED", ExitCode: -1, GroupStopped: true}
								}
								return journal.ExecutionResult{Outcome: "SUCCESS", ExitCode: 0, GroupStopped: true}
							}
							err = manager.executeWithRunner(ctx, filepath.Join(dir, node+"-work"), r, runSpec{timeout: time.Second}, mockRunner)
						}
						if err != nil {
							errs <- err
						}
					}
				})
			}
			for _, x := range prepared {
				in <- x
			}
			close(in)
			prepWorkers.Wait()
			close(errs)
			for err := range errs {
				must(err)
			}
			count, oldest, err := local.ReportBacklog(ctx)
			must(err)
			if count != run.n {
				t.Fatal(count, run.n)
			}
			prep := time.Since(startPrep)
			if multi {
				prepareMu.Unlock()
				locked = false
				markReady()
				for _, donePrep := range ready {
					select {
					case <-donePrep:
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					}
				}
			}
			work, stop := context.WithCancel(ctx)
			done := make(chan struct{})
			stats := &reporterStats{}
			poolBefore := db.Stats()
			started := time.Now()
			go func() { defer close(done); manager.reportResults(work, run.workers, stats, log, stop) }()
			defer func() { stop(); <-done }()
			var heap uint64
			var goroutines int
			for stats.confirmed.Load() < int64(run.n) {
				select {
				case <-work.Done():
					t.Fatal(stats.confirmed.Load(), stats.retries.Load(), stats.blocked.Load(), work.Err())
				case <-time.After(25 * time.Millisecond):
					var m runtime.MemStats
					runtime.ReadMemStats(&m)
					heap = max(heap, m.HeapAlloc)
					goroutines = max(goroutines, runtime.NumGoroutine())
				}
			}
			elapsed := time.Since(started)
			stop()
			<-done
			stopKeep()
			<-hbdone
			poolAfter := db.Stats()
			var center int
			must(db.QueryRowContext(ctx, `SELECT COUNT(*) FROM execution_reports t JOIN execution_attempts a ON a.id=t.attempt_id WHERE a.executor_id=?`, node).Scan(&center))
			if center != run.n || failures != 0 {
				t.Fatal(center, failures)
			}
			if info, err := os.Stat(local.Path()); err == nil {
				t.Log("sqlite bytes", info.Size())
			}
			slices.Sort(samples)
			var percentiles [3]int64
			for i, p := range []int{50, 95, 99} {
				percentiles[i] = samples[(len(samples)*p-1)/100]
			}
			v := map[string]any{"simulated_with_formal_t7": run.n, "center_unique": center, "local_confirmed": stats.confirmed.Load(),
				"workers": run.workers, "prepare_seconds": prep.Seconds(), "drain_seconds": elapsed.Seconds(), "local_confirmed_per_s": float64(run.n) / elapsed.Seconds(),
				"rpc_latency_us": percentiles, "rpc_accepted": stats.accepted.Load(), "peak_in_flight": stats.peak.Load(), "replays": stats.replays.Load(),
				"blocked": stats.blocked.Load(), "retries": stats.retries.Load(), "scanned": stats.scanned.Load(), "sampled_heap_peak_bytes": heap,
				"sampled_goroutines_peak": goroutines, "heartbeat_success_including_prep": beats, "heartbeat_failures": failures, "confirm_total_us": stats.confirmMicros.Load(),
				"pool_wait_count": poolAfter.WaitCount - poolBefore.WaitCount, "pool_wait_us": (poolAfter.WaitDuration - poolBefore.WaitDuration).Microseconds(),
				"oldest_backlog_us_at_start": started.Sub(time.UnixMicro(oldest)).Microseconds(), "sqlite_confirm_transactions": stats.confirmed.Load()}
			raw, err := json.MarshalIndent(v, "", "  ")
			must(err)
			must(os.WriteFile(filepath.Join(dir, fmt.Sprintf("reporter-%d-w%d-v%d.json", run.n, run.workers, index)), raw, 0600))
			t.Log(string(raw))
		})
	}
}
