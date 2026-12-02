package outbox

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"

	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gemhr/TaskMesh/internal/platform/broker"
	amqp "github.com/rabbitmq/amqp091-go"
)

func TestWP3Child(t *testing.T) {
	prefix := os.Getenv("TASKMESH_WP3_CHILD")
	if prefix == "" {
		t.Skip("由 WP3 父进程启动")
	}
	ctx, db, _, _ := realDispatchFixture(t)
	s := New(db)
	p := newRealPool(t, ctx, 8)
	write := func(suffix string, value any) {
		data, err := json.Marshal(value)
		requireOK(t, err)
		temp := prefix + suffix + ".tmp"
		requireOK(t, os.WriteFile(temp, data, 0600))
		requireOK(t, os.Rename(temp, prefix+suffix))
	}
	barrier := func(value any) {
		write(".barrier", value)
		waitFor(t, ctx, func() bool { _, e := os.Stat(prefix + ".release"); return e == nil })
	}
	var store DispatchStore = s
	if os.Getenv("TASKMESH_WP3_POINT") == "before-publish" {
		store = preflightHook{Store: s, before: func() { barrier(map[string]int{"pid": os.Getpid()}) }}
	}
	if os.Getenv("TASKMESH_WP3_POINT") == "after-ack" {
		store = childSettleHook{Store: s, barrier: barrier}
	}
	dc := configReal(os.Getenv("TASKMESH_WP3_OWNER"), 8)
	dc.Lease = 6 * time.Second
	dc.SendReserve = time.Second
	stats := runReal(t, ctx, store, p, dc)
	write(".stats", stats)
}

type childSettleHook struct {
	*Store
	barrier func(any)
}

func (s childSettleHook) SettleBatch(ctx context.Context, b []Observation) ([]Verdict, ClaimStats, error) {
	s.barrier(map[string]any{"pid": os.Getpid(), "results": b})
	return s.Store.SettleBatch(ctx, b)
}

type recoveryProcess struct {
	cmd  *exec.Cmd
	path string
	done chan struct{}
	err  error
}

func spawnWP3(t *testing.T, ctx context.Context, name, owner, point string) *recoveryProcess {
	t.Helper()
	path := filepath.Join(os.Getenv("TASKMESH_DISPATCH_EVIDENCE"), name)
	out, err := os.Create(path + ".log")
	requireOK(t, err)
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestWP3Child$", "-test.v")
	cmd.Env = append(os.Environ(), "TASKMESH_WP3_CHILD="+path, "TASKMESH_WP3_OWNER="+owner, "TASKMESH_WP3_POINT="+point)
	cmd.Stdout = out
	cmd.Stderr = out
	requireOK(t, cmd.Start())
	p := &recoveryProcess{cmd: cmd, path: path, done: make(chan struct{})}
	go func() { defer close(p.done); p.err = cmd.Wait(); _ = out.Close() }()
	t.Cleanup(func() {
		select {
		case <-p.done:
		default:
			_ = p.cmd.Process.Kill()
			<-p.done
		}
	})
	return p
}

func (p *recoveryProcess) wait(t *testing.T, ctx context.Context, killed bool) {
	t.Helper()
	select {
	case <-p.done:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if killed == (p.err == nil) {
		t.Fatalf("进程退出结果 %v，kill=%t", p.err, killed)
	}
}
func (p *recoveryProcess) reached(t *testing.T, ctx context.Context) []byte {
	t.Helper()
	var data []byte
	waitFor(t, ctx, func() bool {
		select {
		case <-p.done:
			t.Fatalf("屏障前子进程退出 %v", p.err)
		default:
		}
		data, _ = os.ReadFile(p.path + ".barrier")
		return len(data) > 0
	})
	return data
}

type persistedClaim struct {
	Status, Owner, Lease, MessageID string
	Generation, Attempt, Unit       int64
	Observations                    int
}

func persistSnapshot(t *testing.T, ctx context.Context, db *sql.DB, id string) persistedClaim {
	t.Helper()
	var x persistedClaim
	requireOK(t, db.QueryRowContext(ctx, `SELECT o.status,COALESCE(o.owner,''),COALESCE(CAST(o.lease_until AS CHAR),''),
 o.message_id,o.claim_generation,o.attempt_id,a.execution_unit_id,
 (SELECT COUNT(*) FROM outbox_publish_observations p WHERE p.message_id=o.message_id)
 FROM outbox_events o JOIN execution_attempts a ON a.id=o.attempt_id WHERE o.message_id=?`, id).Scan(&x.Status, &x.Owner, &x.Lease, &x.MessageID, &x.Generation, &x.Attempt, &x.Unit, &x.Observations))
	return x
}
func expireNaturally(t *testing.T, ctx context.Context, db *sql.DB, id string) {
	t.Helper()
	waitFor(t, ctx, func() bool {
		var due bool
		requireOK(t, db.QueryRowContext(ctx, "SELECT lease_until<=UTC_TIMESTAMP(6) FROM outbox_events WHERE message_id=?", id).Scan(&due))
		return due
	})
}
func countQueue(t *testing.T, ch *amqp.Channel, queue string) int {
	t.Helper()
	q, err := ch.QueueInspect(queue)
	requireOK(t, err)
	return q.Messages
}

func TestWP3Recovery(t *testing.T) {
	ctx, db, ch, cfg := realDispatchFixture(t)
	for _, scenario := range []struct {
		name, point string
		kill, same  bool
		first       int
	}{
		{"f1", "before-publish", true, false, 0},
		{"f3", "after-ack", true, false, 1},
		{"f5-new", "after-ack", false, false, 1},
		{"f5-same", "after-ack", false, true, 1},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			expected := map[string]auditMessage{}
			_, queue := addRoute(t, ctx, db, ch, scenario.name, 1, expected)
			var id string
			for id = range expected {
			}
			started := time.Now()
			old := spawnWP3(t, ctx, scenario.name+"-old", "old-"+scenario.name, scenario.point)
			marker := old.reached(t, ctx)
			before := persistSnapshot(t, ctx, db, id)
			arrived := countQueue(t, ch, queue)
			if before.Status != "CLAIMED" || before.Generation != 1 || before.Observations != 0 || arrived != scenario.first {
				t.Fatal(before, arrived, string(marker))
			}
			if scenario.first == 1 {
				var evidence struct{ Results []Observation }
				requireOK(t, json.Unmarshal(marker, &evidence))
				if len(evidence.Results) != 1 || evidence.Results[0].MessageID != id || evidence.Results[0].Outcome != ObservedRouted {
					t.Fatal(string(marker))
				}
			}
			if scenario.kill {
				requireOK(t, old.cmd.Process.Kill())
				old.wait(t, ctx, true)
			}
			afterKill := persistSnapshot(t, ctx, db, id)
			if afterKill != before {
				t.Fatal(afterKill, before)
			}
			expireNaturally(t, ctx, db, id)
			newOwner := "new-" + scenario.name
			if scenario.same {
				newOwner = before.Owner
			}
			recoveryStart := time.Now()
			next := spawnWP3(t, ctx, scenario.name+"-new", newOwner, "")
			next.wait(t, ctx, false)
			recoverySeconds := time.Since(recoveryStart).Seconds()
			after := persistSnapshot(t, ctx, db, id)
			if after.Status != "PUBLISHED" || after.Generation != 2 || after.Observations != 1 || after.Attempt != before.Attempt || after.Unit != before.Unit {
				t.Fatal(after)
			}
			if !scenario.kill {
				requireOK(t, os.WriteFile(old.path+".release", nil, 0600))
				old.wait(t, ctx, false)
				after = persistSnapshot(t, ctx, db, id)
				var oldDecision string
				requireOK(t, db.QueryRowContext(ctx, "SELECT decision FROM outbox_publish_observations WHERE message_id=? AND claim_generation=1", id).Scan(&oldDecision))
				if oldDecision != "OWNERSHIP_LOST" || after.Generation != 2 || after.Status != "PUBLISHED" || after.Observations != 2 {
					t.Fatal(oldDecision, after)
				}
			}
			messages := auditRecovery(t, ctx, ch, queue, expected[id], id, 1+scenario.first)
			writeWP3(t, scenario.name, map[string]any{"old_pid": old.cmd.Process.Pid, "new_pid": next.cmd.Process.Pid, "forced_kill": scenario.kill, "old_exit_code": old.cmd.ProcessState.ExitCode(), "new_exit_code": next.cmd.ProcessState.ExitCode(),
				"barrier": json.RawMessage(marker), "before": before, "after_kill": afterKill, "after_recovery": after, "broker_before": arrived,
				"deliveries": messages, "duplicate": scenario.first, "unique": 1, "elapsed_seconds": time.Since(started).Seconds(), "recovery_seconds": recoverySeconds})
			t.Logf("%s old PID %d、new PID %d、Broker 原始 %d、最终投递 %d、重复 %d、代次 1→2", scenario.name, old.cmd.Process.Pid, next.cmd.Process.Pid, arrived, len(messages), scenario.first)
		})
	}
	t.Run("retry", func(t *testing.T) { verifyRetryWP3(t, ctx, db, ch) })
	t.Run("f2", func(t *testing.T) { verifyUnknownWP3(t, ctx, db, ch, false) })
	t.Run("f4", func(t *testing.T) { verifyAmbiguousWP3(t, ctx, db, ch) })
	t.Run("f4-lost-commit", func(t *testing.T) { verifyLostCommitWP3(t, ctx, db, ch, cfg) })
	t.Run("f8", func(t *testing.T) { verifyUnknownWP3(t, ctx, db, ch, true) })
	t.Run("f7", func(t *testing.T) { verifyMixedRestartWP3(t, ctx, db, ch) })

}

func auditRecovery(t *testing.T, ctx context.Context, ch *amqp.Channel, queue string, want auditMessage, id string, n int) []map[string]any {
	t.Helper()
	if countQueue(t, ch, queue) != n {
		t.Fatal("恢复队列数量错误", queue, n)
	}
	in, err := ch.Consume(queue, "recovery-"+queue, false, false, false, false, nil)
	requireOK(t, err)
	out := make([]map[string]any, 0, n)
	for range n {
		select {
		case m := <-in:
			if m.MessageId != id || m.RoutingKey != want.route || m.Exchange != broker.Exchange || m.DeliveryMode != amqp.Persistent || !bytes.Equal(m.Body, want.body) {
				t.Fatal(m.MessageId, m.RoutingKey)
			}
			requireOK(t, m.Ack(false))
			out = append(out, map[string]any{"id": m.MessageId, "route": m.RoutingKey, "body": json.RawMessage(m.Body), "ack": true})
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	requireOK(t, ch.Cancel("recovery-"+queue, false))
	if countQueue(t, ch, queue) != 0 {
		t.Fatal("恢复队列残留")
	}
	return out
}

func verifyRetryWP3(t *testing.T, ctx context.Context, db *sql.DB, ch *amqp.Channel) {
	expected := map[string]auditMessage{}
	_, queue := addRoute(t, ctx, db, ch, "retry-policy", 1, expected)
	var id string
	for id = range expected {
	}
	s := New(db)
	var delays []int
	for i := range 3 {
		c := claimOne(t, ctx, s, "retry-policy", 30*time.Second)
		obs := Observation{Ownership: c.Ownership, Outcome: ObservedUnknown, Reason: "fixture_unknown"}
		if i == 2 {
			obs.Outcome, obs.Reason = ObservedRejected, "invalid_envelope"
		}
		out, _, err := s.SettleBatch(ctx, []Observation{obs})
		requireOK(t, err)
		if out[0].Decision != Updated {
			t.Fatal(out)
		}
		var count int
		var date string
		requireOK(t, db.QueryRowContext(ctx, "SELECT retry_count,CAST(next_attempt_at AS CHAR) FROM outbox_events WHERE message_id=?", id).Scan(&count, &date))
		if count != i+1 {
			t.Fatal(count, i)
		}
		if i == 2 {
			if !strings.HasPrefix(date, "9999-12-31") {
				t.Fatal(date)
			}
			assertEmpty(t, ctx, s)
			break
		}
		var delay int
		requireOK(t, db.QueryRowContext(ctx, "SELECT TIMESTAMPDIFF(SECOND,UTC_TIMESTAMP(6),next_attempt_at) FROM outbox_events WHERE message_id=?", id).Scan(&delay))
		if delay < 14*(i+1) || delay > 30*(i+1) {
			t.Fatal(i, delay)
		}
		delays = append(delays, delay)
		assertEmpty(t, ctx, s)
		_, err = db.ExecContext(ctx, "UPDATE outbox_events SET next_attempt_at=UTC_TIMESTAMP(6) WHERE message_id=?", id)
		requireOK(t, err)
	}
	if countQueue(t, ch, queue) != 0 {
		t.Fatal("策略测试未经过网络")
	}
	writeWP3(t, "retry-policy", map[string]any{"id": id, "delays_seconds": delays, "manual_boundary": true})
}
