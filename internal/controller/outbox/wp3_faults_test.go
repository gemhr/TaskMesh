package outbox

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

func pauseConfirmProxy(t *testing.T, upstream string) (string, *atomic.Bool, <-chan struct{}, func()) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	requireOK(t, err)
	broken := make(chan struct{})
	held := make(chan struct{})
	var once sync.Once
	stop := func() { once.Do(func() { close(broken) }) }
	t.Cleanup(func() { stop(); _ = listener.Close() })
	var pause atomic.Bool
	go func() {
		first := true
		for {
			downstream, e := listener.Accept()
			if e != nil {
				return
			}
			brokerSide, e := net.DialTimeout("tcp", upstream, time.Second)
			if e != nil {
				_ = downstream.Close()
				continue
			}
			go func(trap bool) {
				defer downstream.Close()
				defer brokerSide.Close()
				go func() { _, _ = io.Copy(brokerSide, downstream); _ = brokerSide.Close() }()
				buffer := make([]byte, 32768)
				for {
					n, e := brokerSide.Read(buffer)
					if n > 0 {
						if trap && pause.Load() {
							close(held)
							<-broken
							return
						}
						if _, err := downstream.Write(buffer[:n]); err != nil {
							return
						}
					}
					if e != nil {
						return
					}
				}
			}(first)
			first = false
		}
	}()
	return listener.Addr().String(), &pause, held, stop
}

func verifyUnknownWP3(t *testing.T, ctx context.Context, db *sql.DB, ch *amqp.Channel, stopJob bool) {
	key := "f2-unknown"
	if stopJob {
		key = "f8-stop"
	}
	expected := map[string]auditMessage{}
	job, queue := addRoute(t, ctx, db, ch, key, 1, expected)
	var id string
	for id = range expected {
	}
	address, pause, held, breakLink := pauseConfirmProxy(t, os.Getenv("TASKMESH_AMQP_ADDR"))
	t.Setenv("TASKMESH_AMQP_ADDR", address)
	p := newRealPool(t, ctx, 8)
	defer func() {
		stop, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		requireOK(t, p.Close(stop))
	}()
	waitFor(t, ctx, func() bool { return p.Status().Slots[0].Ready })
	pause.Store(true)
	d, err := NewDispatcher(New(db), p, configReal(key, 8))
	requireOK(t, err)
	type result struct {
		s DispatchStats
		e error
	}
	done := make(chan result, 1)
	go func() { s, e := d.Run(ctx); done <- result{s, e} }()
	select {
	case <-held:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	waitFor(t, ctx, func() bool { return countQueue(t, ch, queue) == 1 })
	if stopJob {
		_, err = db.ExecContext(ctx, "UPDATE jobs SET status='CANCELLING',stop_reason='fixture' WHERE id=?", job)
		requireOK(t, err)
	}
	breakLink()
	var r result
	select {
	case r = <-done:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	requireOK(t, r.e)
	if r.s.Outcomes[ObservedUnknown] != 1 || r.s.Published != 0 {
		t.Fatal(r.s)
	}
	before := persistSnapshot(t, ctx, db, id)
	var decision, outcome string
	requireOK(t, db.QueryRowContext(ctx, "SELECT decision,outcome FROM outbox_publish_observations WHERE message_id=? AND claim_generation=1", id).Scan(&decision, &outcome))
	if outcome != "UNKNOWN" {
		t.Fatal(outcome)
	}
	if stopJob {
		if decision != "STATE_CONFLICT" || before.Status != "CLAIMED" {
			t.Fatal(before, decision)
		}
		// 再验证已停止命令在 Lease 到期后仍无资格。
		_, err = db.ExecContext(ctx, "UPDATE outbox_events SET lease_until=UTC_TIMESTAMP(6) WHERE message_id=?", id)
		requireOK(t, err)
		assertEmpty(t, ctx, New(db))
		messages := auditRecovery(t, ctx, ch, queue, expected[id], id, 1)
		writeWP3(t, "f8", map[string]any{"before": before, "decision": decision, "deliveries": messages, "stats": r.s})
	} else {
		if decision != "UPDATED" || before.Status != "PENDING" {
			t.Fatal(before, decision)
		}
		assertEmpty(t, ctx, New(db))
		// 缩短等待，保留并检查原持久退避证据。
		var policyTime string
		requireOK(t, db.QueryRowContext(ctx, "SELECT CAST(next_attempt_at AS CHAR) FROM outbox_events WHERE message_id=? AND next_attempt_at>UTC_TIMESTAMP(6)", id).Scan(&policyTime))
		_, err = db.ExecContext(ctx, "UPDATE outbox_events SET next_attempt_at=UTC_TIMESTAMP(6) WHERE message_id=?", id)
		requireOK(t, err)
		next := spawnWP3(t, ctx, "f2-new", "f2-new", "")
		next.wait(t, ctx, false)
		after := persistSnapshot(t, ctx, db, id)
		if after.Generation != 2 || after.Status != "PUBLISHED" || after.Attempt != before.Attempt {
			t.Fatal(after)
		}
		messages := auditRecovery(t, ctx, ch, queue, expected[id], id, 2)
		writeWP3(t, "f2", map[string]any{"before": before, "after": after, "next_retry": policyTime, "decision": decision, "deliveries": messages, "duplicate": 1, "stats": r.s})
	}
}

type committedResponseLost struct {
	*Store
	first bool
}

func (s *committedResponseLost) SettleBatch(ctx context.Context, b []Observation) ([]Verdict, ClaimStats, error) {
	v, st, e := s.Store.SettleBatch(ctx, b)
	if e == nil && !s.first {
		s.first = true
		return nil, st, ErrCommitUnknown
	}
	return v, st, e
}
func verifyAmbiguousWP3(t *testing.T, ctx context.Context, db *sql.DB, ch *amqp.Channel) {
	expected := map[string]auditMessage{}
	_, queue := addRoute(t, ctx, db, ch, "f4-ambiguous", 2, expected)
	s := &committedResponseLost{Store: New(db)}
	p := newRealPool(t, ctx, 8)
	stats := runReal(t, ctx, s, p, configReal("f4-ambiguous", 8))
	if stats.Published != 2 || stats.Resolves != 1 || stats.SettlementErrors != 1 || stats.HandedOff != 0 {
		t.Fatal(stats)
	}
	for id := range expected {
		snapshot := persistSnapshot(t, ctx, db, id)
		if snapshot.Observations != 1 || snapshot.Status != "PUBLISHED" || snapshot.Generation != 1 {
			t.Fatal(snapshot)
		}
	}
	auditQueues(t, ctx, ch, map[string]int{queue: 2}, expected)
	writeWP3(t, "f4", map[string]any{"injection": "真实事务提交后，由测试包装层替换返回结果；未丢弃 TCP COMMIT 响应", "stats": stats})
}

func verifyMixedRestartWP3(t *testing.T, ctx context.Context, db *sql.DB, ch *amqp.Channel) {
	expected := map[string]auditMessage{}
	queues := map[string]int{}
	type hold struct {
		id   string
		want string
		gen  int64
	}
	check := []hold{}
	for i, item := range []struct {
		sql, want string
		gen       int64
		deliver   bool
	}{
		{"", "PUBLISHED", 1, true},
		{"status='CLAIMED',owner='expired',claim_generation=1,lease_until=UTC_TIMESTAMP(6)", "PUBLISHED", 2, true},
		{"status='CLAIMED',owner='other',claim_generation=1,lease_until=UTC_TIMESTAMP(6)+INTERVAL 1 HOUR", "CLAIMED", 1, false},
		{"next_attempt_at=UTC_TIMESTAMP(6)+INTERVAL 1 HOUR", "PENDING", 0, false},
		{"next_attempt_at=UTC_TIMESTAMP(6)-INTERVAL 1 SECOND", "PUBLISHED", 1, true},
		{"status='PUBLISHED'", "PUBLISHED", 0, false},
		{"status='VOID'", "VOID", 0, false},
		{"", "PENDING", 0, false},
	} {
		data := map[string]auditMessage{}
		job, queue := addRoute(t, ctx, db, ch, fmt.Sprintf("f7-%d", i), 1, data)
		for id, msg := range data {
			if item.sql != "" {
				_, err := db.ExecContext(ctx, "UPDATE outbox_events SET "+item.sql+" WHERE message_id=?", id)
				requireOK(t, err)
			}
			if i == 7 {
				_, err := db.ExecContext(ctx, "UPDATE jobs SET status='CANCELLING',stop_reason='fixture' WHERE id=?", job)
				requireOK(t, err)
			}
			if i == 3 || i == 4 {
				_, err := db.ExecContext(ctx, "UPDATE outbox_events SET claim_generation=1,retry_count=1 WHERE message_id=?", id)
				requireOK(t, err)
				_, err = db.ExecContext(ctx, "INSERT INTO outbox_publish_observations VALUES (?,1,'old','UNKNOWN',0,'fixture','UPDATED',UTC_TIMESTAMP(6))", id)
				requireOK(t, err)
				item.gen++
			}
			check = append(check, hold{id, item.want, item.gen})
			if item.deliver {
				queues[queue] = 1
				expected[id] = msg
			}
		}
	}
	next := spawnWP3(t, ctx, "f7-new", "f7-new", "")
	next.wait(t, ctx, false)
	snapshots := make([]persistedClaim, 0, len(check))
	for _, x := range check {
		v := persistSnapshot(t, ctx, db, x.id)
		if x.want != v.Status || x.gen != v.Generation {
			t.Fatal(x, v)
		}
		snapshots = append(snapshots, v)
	}
	auditQueues(t, ctx, ch, queues, expected)
	writeWP3(t, "f7", map[string]any{"pid": next.cmd.Process.Pid, "snapshots": snapshots, "consumed": len(expected)})
}
