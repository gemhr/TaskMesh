package session

import (
	"context"
	"database/sql"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"google.golang.org/grpc/status"
)

type controlRound struct {
	Started, Ended time.Time
	Seconds, Rate  float64
	Success        int
	Reject         map[string]int
	Micros         [3]int64
	MySQLDelta     map[string]int64
}

func mysqlCounters(t *testing.T, ctx context.Context, db *sql.DB) map[string]int64 {
	t.Helper()
	rows, err := db.QueryContext(ctx, `SHOW GLOBAL STATUS WHERE Variable_name IN
 ('Com_begin','Com_commit','Com_rollback','Com_insert','Com_update','Com_select','Innodb_row_lock_waits','Innodb_row_lock_time','Innodb_deadlocks','Threads_connected')`)
	must(t, err)
	defer rows.Close()
	out := map[string]int64{}
	for rows.Next() {
		var key string
		var n int64
		must(t, rows.Scan(&key, &n))
		out[key] = n
	}
	must(t, rows.Err())
	return out
}
func controlLoad(t *testing.T, ctx context.Context, db *sql.DB, n int, pace time.Duration, invoke func(context.Context, int, int) error) controlRound {
	t.Helper()
	return controlLoadWith(t, ctx, db, n, pace, 32, time.Second, invoke)
}

func controlLoadWith(t *testing.T, ctx context.Context, db *sql.DB, n int, pace time.Duration, workers int, deadline time.Duration, invoke func(context.Context, int, int) error) controlRound {
	t.Helper()
	before := mysqlCounters(t, ctx, db)
	type sample struct {
		lat  int64
		code string
	}
	in := make(chan int, 128)
	out := make(chan sample, n)
	var wg sync.WaitGroup
	for i := range workers {
		wg.Go(func() {
			for index := range in {
				start := time.Now()
				call, cancel := context.WithTimeout(ctx, deadline)
				err := invoke(call, index, i%8)
				cancel()
				out <- sample{time.Since(start).Microseconds(), status.Code(err).String()}
			}
		})
	}
	start := time.Now()
	order := make([]int, n)
	if pace == 0 {
		order = rand.Perm(n)
	} else {
		for i := range order {
			order[i] = i
		}
	}
	for i, index := range order {
		if pace > 0 {
			at := start.Add(time.Duration(i) * pace / time.Duration(n))
			if wait := time.Until(at); wait > 0 {
				time.Sleep(wait)
			}
		}
		in <- index
	}
	close(in)
	wg.Wait()
	close(out)
	ended := time.Now()
	result := controlRound{Started: start.UTC(), Ended: ended.UTC(), Seconds: ended.Sub(start).Seconds(), Reject: map[string]int{}, MySQLDelta: map[string]int64{}}
	micros := make([]int64, 0, n)
	for r := range out {
		micros = append(micros, r.lat)
		if r.code == "OK" {
			result.Success++
		} else {
			result.Reject[r.code]++
		}
	}
	slices.Sort(micros)
	for i, p := range []int{50, 95, 99} {
		result.Micros[i] = micros[(n*p-1)/100]
	}
	result.Rate = float64(result.Success) / result.Seconds
	for k, value := range mysqlCounters(t, ctx, db) {
		result.MySQLDelta[k] = value - before[k]
	}
	t.Logf("成功 %d/%d，%.1f/s，P50/P95/P99 %vµs，拒绝 %v", result.Success, n, result.Rate, result.Micros, result.Reject)
	return result
}

func TestSessionCapacity(t *testing.T) {
	ctx, db, dir := real(t)
	server := spawn(t, ctx, dir, "capacity-controller", "controller")
	server.ready(t, ctx, `"msg":"service_started"`)
	clients := make([]pb.ExecutorControlClient, 8)
	for i := range clients {
		clients[i] = client(t, os.Getenv("TASKMESH_CONTROLLER_TARGET"))
	}
	const n = 3000
	requests := make([]*pb.RegisterExecutorRequest, n)
	sessions := make([]*pb.ExecutorSession, n)
	for i := range requests {
		requests[i] = request(fmt.Sprintf("stage6-cap-%04d", i), 1)
	}
	registration := controlLoad(t, ctx, db, n, 0, func(call context.Context, i, c int) error {
		s, err := clients[c].RegisterExecutor(call, requests[i])
		if err == nil {
			sessions[i] = s
		}
		return err
	})
	if registration.Success != n {
		evidence(t, dir, "capacity-registration", registration)
		t.Fatal(registration)
	}
	for i, s := range sessions {
		if s.GetSessionEpoch() != 1 || s.GetExecutorId() != requests[i].ExecutorId || s.GetVolumeId() != requests[i].VolumeId {
			t.Fatal(i, s)
		}
	}
	var beats []controlRound
	heartbeatOrder := rand.Perm(n)
	for range 3 {
		beat := controlLoad(t, ctx, db, n, 5*time.Second, func(call context.Context, i, c int) error {
			i = heartbeatOrder[i]
			_, err := clients[c].Heartbeat(call, heart(requests[i], sessions[i]))
			return err
		})
		beats = append(beats, beat)
		if beat.Success != n {
			evidence(t, dir, "capacity-heartbeats-partial", beats)
			t.Fatal(beat)
		}
	}
	recovery := controlLoad(t, ctx, db, n, 0, func(call context.Context, i, c int) error {
		s, err := clients[c].RegisterExecutor(call, requests[i])
		if err == nil && s.GetSessionEpoch() != 1 {
			return fmt.Errorf("unexpected epoch %d", s.SessionEpoch)
		}
		return err
	})
	var nodes, bindings, registrations, expired int
	must(t, db.QueryRowContext(ctx, `SELECT COUNT(*),COALESCE(SUM(lease_until<=UTC_TIMESTAMP(6)),0) FROM executor_nodes
 WHERE id LIKE 'stage6-cap-%' AND session_epoch=1`).Scan(&nodes, &expired))
	must(t, db.QueryRowContext(ctx, `SELECT COUNT(*) FROM executor_bindings WHERE executor_id LIKE 'stage6-cap-%'`).Scan(&bindings))
	must(t, db.QueryRowContext(ctx, `SELECT COUNT(*) FROM executor_registrations WHERE executor_id LIKE 'stage6-cap-%' AND session_epoch=1`).Scan(&registrations))
	evidence(t, dir, "capacity", map[string]any{"logical_nodes": n, "grpc_client_connections": len(clients), "simulator_processes": 1, "controller_processes": 1,
		"registration": registration, "heartbeats": beats, "replay": recovery, "nodes": nodes, "bindings": bindings, "registrations": registrations,
		"expired": expired, "workers": 32, "queue": 128, "controller_pid": server.cmd.Process.Pid})
	if recovery.Success != n || nodes != n || bindings != n || registrations != n || expired != 0 {
		t.Fatal(recovery, nodes, bindings, registrations, expired)
	}
}
