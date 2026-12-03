package session

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/controller/outbox"
	"github.com/gemhr/TaskMesh/internal/executor"
	"github.com/gemhr/TaskMesh/internal/platform/journal"
	"github.com/gemhr/TaskMesh/internal/platform/mysql"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type poolMeasurements struct {
	WaitCount  int64
	WaitMillis int64
	PeakInUse  int64
	PeakOpen   int64
}

func samplePool(db *sql.DB) func() poolMeasurements {
	before := db.Stats()
	done, joined := make(chan struct{}), make(chan struct{})
	var out poolMeasurements
	go func() {
		defer close(joined)
		timer := time.NewTicker(5 * time.Millisecond)
		defer timer.Stop()
		for {
			stats := db.Stats()
			out.PeakInUse = max(out.PeakInUse, int64(stats.InUse))
			out.PeakOpen = max(out.PeakOpen, int64(stats.OpenConnections))
			select {
			case <-timer.C:
			case <-done:
				out.WaitCount = stats.WaitCount - before.WaitCount
				out.WaitMillis = (stats.WaitDuration - before.WaitDuration).Milliseconds()
				return
			}
		}
	}()
	return func() poolMeasurements { close(done); <-joined; return out }
}

func capacityCommands(t *testing.T, ctx context.Context, db *sql.DB, id, label string, n int) []outbox.Claim {
	t.Helper()
	planCommands(t, ctx, db, id, label, n)
	store := outbox.New(db)
	all := make([]outbox.Claim, 0, n)
	for len(all) < n {
		rows, _, err := store.ClaimBatch(ctx, "capacity-"+label, min(500, n-len(all)), time.Minute)
		must(t, err)
		if len(rows) == 0 {
			t.Fatal("缺少正式 Outbox 认领", len(all), n)
		}
		all = append(all, rows...)
	}
	return all
}

func TestCommandCapacity(t *testing.T) {
	ctx, sqlObserver, dir := real(t)
	cfg, err := mysql.FromEnv()
	must(t, err)
	svcDB, err := mysql.Open(ctx, cfg)
	must(t, err)
	defer svcDB.Close()
	svc := New(svcDB)
	addr := serveFixture(t, ctx, svc)
	clients := make([]pb.ExecutorControlClient, 8)
	for i := range clients {
		clients[i] = client(t, addr)
	}
	const target = "t7-capacity"
	local, err := journal.OpenReceiver(ctx, journal.Config{Path: filepath.Join(dir, "capacity-journal.sqlite"), ExecutorID: target})
	must(t, err)
	defer local.Close()
	node := request(target, 1)
	node.VolumeId = local.VolumeID()
	s, err := clients[0].RegisterExecutor(ctx, node)
	must(t, err)
	ident := authIdentity(node, s)
	keep, stop := context.WithCancel(ctx)
	var hb sync.WaitGroup
	hb.Go(func() {
		tick := time.NewTicker(4 * time.Second)
		defer tick.Stop()
		for {
			select {
			case <-keep.Done():
				return
			case <-tick.C:
				call, cancel := context.WithTimeout(keep, time.Second)
				_, _ = clients[0].Heartbeat(call, heart(node, s))
				cancel()
			}
		}
	})
	defer func() { stop(); hb.Wait() }()
	rows := capacityCommands(t, ctx, sqlObserver, target, "dedicated", 1000)
	inputStart := time.Now()
	for lo := 0; lo < len(rows); lo += journal.MaxBatch {
		var inputs []journal.Input
		for _, x := range rows[lo:min(lo+journal.MaxBatch, len(rows))] {
			inputs = append(inputs, journal.Input{MessageID: x.MessageID, Body: x.Envelope})
		}
		_, _, err = local.ReceiveBatch(ctx, s.SessionEpoch, inputs)
		must(t, err)
	}
	sqliteStore := time.Since(inputStart).Microseconds()
	receipts := make([]*pb.CommandReceipt, len(rows))
	for i, x := range rows {
		localReceipt, err := local.Lookup(ctx, x.MessageID)
		must(t, err)
		receipts[i] = wireReceipt(ident, x, localReceipt.Seq)
	}
	stopPool := samplePool(svcDB)
	record := controlLoadWith(t, ctx, sqlObserver, len(rows), 0, cap(svc.commandGate), 2*time.Second, func(ctx context.Context, i, w int) error {
		_, err := clients[w].RecordReceipt(ctx, receipts[i])
		return err
	})
	recordPool := stopPool()
	if record.Success != len(rows) {
		t.Fatal(record)
	}
	localStart := time.Now()
	var cursor int64
	var localCount int
	manager := executor.NewCommandControl(ctx, clients[0], local, ident)
	for {
		batch, err := local.ScanControl(ctx, s.SessionEpoch, cursor, journal.MaxBatch)
		must(t, err)
		if len(batch) == 0 {
			break
		}
		for _, x := range batch {
			must(t, local.ApplyControl(ctx, x, "REGISTERED", false, "", ""))
			cursor = x.Seq
			localCount++
		}
	}
	sqliteRegistration := time.Since(localStart).Microseconds()
	stopPool = samplePool(svcDB)
	var replays atomic.Int64
	var sqliteStartMicros atomic.Int64
	starts := controlLoadWith(t, ctx, sqlObserver, len(rows), 0, cap(svc.commandGate), 4*time.Second, func(ctx context.Context, i, w int) error {
		if i == 0 {
			x, err := local.Lookup(ctx, receipts[i].MessageId)
			if err != nil {
				return err
			}
			before := time.Now()
			_, _, err = manager.AuthorizeStart(ctx, x)
			sqliteStartMicros.Store(time.Since(before).Microseconds())
			return err
		}
		r := &pb.AuthorizeStartRequest{Receipt: receipts[i], RequestId: fmt.Sprintf("%032x", i+1)}
		grant, err := clients[w].AuthorizeStart(ctx, r)
		if err == nil && i%10 == 0 {
			ref, err := clients[w].AuthorizeStart(ctx, r)
			if err != nil {
				return err
			}
			if ref.LaunchId != grant.LaunchId {
				return status.Error(codes.Internal, "grant replay mismatch")
			}
			replays.Add(1)
		}
		return err
	})
	startPool := stopPool()
	var uniqueReceipts, uniqueGrants int
	must(t, sqlObserver.QueryRowContext(ctx, `SELECT COUNT(*) FROM execution_receipts WHERE volume_id=?`, node.VolumeId).Scan(&uniqueReceipts))
	must(t, sqlObserver.QueryRowContext(ctx, `SELECT COUNT(*) FROM execution_start_grants g JOIN execution_attempts a ON a.id=g.attempt_id WHERE a.executor_id=?`, target).Scan(&uniqueGrants))
	evidence(t, dir, "dedicated", map[string]any{"registration": record, "authorization": starts, "registration_pool": recordPool,
		"authorization_pool": startPool, "unique_receipts": uniqueReceipts, "unique_grants": uniqueGrants, "idempotent_grants": replays.Load(),
		"sqlite_stored_us": sqliteStore, "sqlite_registration_us": sqliteRegistration, "sqlite_registration_rows": localCount,
		"sqlite_t7_single_including_rpc_us": sqliteStartMicros.Load(), "workers": cap(svc.commandGate), "connections": 8})
	if uniqueReceipts != len(rows) || uniqueGrants != len(rows) {
		t.Fatal(uniqueReceipts, uniqueGrants)
	}
	mixedRows := capacityCommands(t, ctx, sqlObserver, target, "mixed", 900)
	mixedReceipts := make([]*pb.CommandReceipt, len(mixedRows))
	for lo := 0; lo < len(mixedRows); lo += journal.MaxBatch {
		hi := min(lo+journal.MaxBatch, len(mixedRows))
		var inputs []journal.Input
		for _, x := range mixedRows[lo:hi] {
			inputs = append(inputs, journal.Input{MessageID: x.MessageID, Body: x.Envelope})
		}
		_, _, err = local.ReceiveBatch(ctx, s.SessionEpoch, inputs)
		must(t, err)
		for i := lo; i < hi; i++ {
			x, err := local.Lookup(ctx, mixedRows[i].MessageID)
			must(t, err)
			mixedReceipts[i] = wireReceipt(ident, mixedRows[i], x.Seq)
		}
	}
	const logical = 3000
	requests := make([]*pb.RegisterExecutorRequest, logical)
	sessions := make([]*pb.ExecutorSession, logical)
	reg := controlLoad(t, ctx, sqlObserver, logical, 0, func(ctx context.Context, i, w int) error {
		requests[i] = request(fmt.Sprintf("t7-mixed-%04d", i), 1)
		var err error
		sessions[i], err = clients[w].RegisterExecutor(ctx, requests[i])
		return err
	})
	if reg.Success != logical {
		t.Fatal(reg)
	}
	stopPool = samplePool(svcDB)
	var mixed controlRound
	var registeredCount, authorizedCount atomic.Int64
	var mixedWork sync.WaitGroup
	mixedWork.Go(func() {
		mixed = controlLoadWith(t, ctx, sqlObserver, len(mixedRows), 15*time.Second, cap(svc.commandGate), 4*time.Second, func(ctx context.Context, i, w int) error {
			recv := mixedReceipts[i]
			receiptCtx, stopReceipt := context.WithTimeout(ctx, 2*time.Second)
			_, err := clients[w].RecordReceipt(receiptCtx, recv)
			stopReceipt()
			if err != nil {
				return err
			}
			registeredCount.Add(1)
			startCtx, stopStart := context.WithTimeout(ctx, 2*time.Second)
			_, err = clients[w].AuthorizeStart(startCtx, &pb.AuthorizeStartRequest{Receipt: recv, RequestId: fmt.Sprintf("%032x", 10000+i)})
			stopStart()
			if err == nil {
				authorizedCount.Add(1)
			}
			return err
		})
	})
	beats := make([]controlRound, 0, 3)
	for range 3 {
		beats = append(beats, controlLoad(t, ctx, sqlObserver, logical, 5*time.Second, func(ctx context.Context, i, w int) error {
			_, err := clients[w].Heartbeat(ctx, heart(requests[i], sessions[i]))
			return err
		}))
	}
	mixedWork.Wait()
	mixedPool := stopPool()
	var expired int
	must(t, sqlObserver.QueryRowContext(ctx, `SELECT COUNT(*) FROM executor_nodes WHERE id LIKE 't7-mixed-%'
 AND lease_until<=UTC_TIMESTAMP(6)`).Scan(&expired))
	evidence(t, dir, "mixed", map[string]any{"initial_registration": reg, "heartbeats": beats, "commands": mixed,
		"registered": registeredCount.Load(), "authorized": authorizedCount.Load(), "pool": mixedPool, "expired": expired,
		"logical_executors": logical, "grpc_connections": 8, "host_processes": 1, "controller_service_instances": 1,
		"transport": "real gRPC loopback, official handler and MySQL transactions, server and simulator in the test process"})
	if expired != 0 || authorizedCount.Load() != int64(len(mixedRows)) {
		t.Fatal(expired, authorizedCount.Load(), mixed)
	}
	for _, b := range beats {
		if b.Success != logical {
			t.Fatal(b)
		}
	}
}
