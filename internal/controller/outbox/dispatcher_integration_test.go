package outbox

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"

	"sync/atomic"
	"testing"
	"time"

	"github.com/gemhr/TaskMesh/internal/controller/jobstop"
	"github.com/gemhr/TaskMesh/internal/platform/broker"
	"github.com/gemhr/TaskMesh/internal/platform/mysql"
	amqp "github.com/rabbitmq/amqp091-go"
)

func realDispatchFixture(t *testing.T) (context.Context, *sql.DB, *amqp.Channel, mysql.Config) {
	t.Helper()
	if c := os.Getenv("TASKMESH_DISPATCH_BROKER"); !strings.HasPrefix(c, "tm-stage4-wp2-") && !strings.HasPrefix(c, "tm-stage4-wp3-") && !strings.HasPrefix(c, "tm-stage5-wp3-") && !strings.HasPrefix(c, "tm-stage8-wp1-") {
		t.Skip("需要隔离的 WP2 MySQL 与 RabbitMQ")
	}
	ctx, db, cfg := openFixture(t)
	conn, err := broker.Dial(ctx, 3*time.Second)
	requireOK(t, err)
	t.Cleanup(func() { _ = conn.CloseDeadline(time.Now().Add(time.Second)) })
	ch, err := conn.Channel()
	requireOK(t, err)
	requireOK(t, ch.Qos(128, 0, false))
	return ctx, db, ch, cfg
}

func newRealPool(t *testing.T, ctx context.Context, window int) *broker.PublishPool {
	t.Helper()
	p, err := broker.NewPublishPool(ctx, broker.PoolConfig{Connections: 1, Channels: 1, Window: window, GlobalWindow: window, ConfirmTimeout: 5 * time.Second, IOTimeout: 3 * time.Second})
	requireOK(t, err)
	t.Cleanup(func() {
		stop, cancel := context.WithTimeout(context.Background(), 9*time.Second)
		defer cancel()
		requireOK(t, p.Close(stop))
	})
	return p
}

type auditMessage struct {
	route string
	body  []byte
}

func addRoute(t *testing.T, ctx context.Context, db *sql.DB, ch *amqp.Channel, key string, count int, expected map[string]auditMessage) (int64, string) {
	t.Helper()
	return addRouteAtEpoch(t, ctx, db, ch, key, count, expected, 1)
}

func addRouteAtEpoch(t *testing.T, ctx context.Context, db *sql.DB, ch *amqp.Channel, key string, count int, expected map[string]auditMessage, epoch int64) (int64, string) {
	t.Helper()
	job, items := generateFixtureAtEpoch(t, ctx, db, key, count, epoch)
	var route string
	for _, e := range items {
		route = e.ExecutorID
		break
	}
	queue := ""
	if ch != nil {
		var err error
		queue, err = broker.Declare(ch, route)
		requireOK(t, err)
	}
	rows, err := db.QueryContext(ctx, `SELECT o.message_id,o.envelope FROM outbox_events o
 JOIN execution_attempts a ON a.id=o.attempt_id JOIN execution_units u ON u.id=a.execution_unit_id
 WHERE u.job_id=?`, job)
	requireOK(t, err)
	defer rows.Close()
	for rows.Next() {
		var id string
		var body []byte
		requireOK(t, rows.Scan(&id, &body))
		expected[id] = auditMessage{route, body}
	}
	requireOK(t, rows.Err())
	return job, queue
}

func auditQueues(t *testing.T, ctx context.Context, ch *amqp.Channel, queues map[string]int, expected map[string]auditMessage) {
	t.Helper()
	seen := map[string]bool{}
	for queue, count := range queues {
		info, err := ch.QueueInspect(queue)
		requireOK(t, err)
		if info.Messages != count {
			t.Fatalf("队列 %s 积压 %d 预期 %d", queue, info.Messages, count)
		}
		in, err := ch.Consume(queue, queue, false, false, false, false, nil)
		requireOK(t, err)
		for range count {
			select {
			case m, ok := <-in:
				want, exists := expected[m.MessageId]
				if !ok || !exists || seen[m.MessageId] || want.route != m.RoutingKey || m.Exchange != broker.Exchange ||
					m.DeliveryMode != amqp.Persistent || m.ContentType != "application/json" || !bytes.Equal(want.body, m.Body) {
					t.Fatalf("消息对账失败 %q", m.MessageId)
				}
				seen[m.MessageId] = true
				requireOK(t, m.Ack(false))
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
		requireOK(t, ch.Cancel(queue, false))
		info, err = ch.QueueInspect(queue)
		requireOK(t, err)
		if info.Messages != 0 {
			t.Fatal(info)
		}
	}
	if len(seen) != len(expected) {
		t.Fatalf("消费 %d 预期 %d", len(seen), len(expected))
	}
}

func TestDispatchRealPerformance(t *testing.T) {
	ctx, db, ch, dbCfg := realDispatchFixture(t)
	dbCfg.MaxOpen, dbCfg.MaxIdle = 2, 2
	dispatchDB, err := mysql.Open(ctx, dbCfg)
	requireOK(t, err)
	defer dispatchDB.Close()
	var redo, binlog, syncBin int
	var mysqlVersion, isolation string
	requireOK(t, db.QueryRowContext(ctx, "SELECT VERSION(),@@transaction_isolation,@@innodb_flush_log_at_trx_commit,@@log_bin,@@sync_binlog").Scan(&mysqlVersion, &isolation, &redo, &binlog, &syncBin))
	if redo != 1 || binlog != 1 || syncBin != 1 || isolation != "REPEATABLE-READ" {
		t.Fatal("不符合持久化口径")
	}
	for _, round := range []struct {
		name                  string
		count, budget, settle int
	}{
		{"small", 1000, 256, 64}, {"bounded", 10000, 256, 64}, {"overlap", 10000, 512, 128}, {"overlap-repeat", 10000, 512, 128}, {"bounded-repeat", 10000, 256, 64},
	} {
		t.Run(round.name, func(t *testing.T) {
			expected := map[string]auditMessage{}
			queues := map[string]int{}
			generateAt := time.Now()
			for i := range 16 {
				count := round.count / 16
				if i < round.count%16 {
					count++
				}
				_, queue := addRoute(t, ctx, db, ch, fmt.Sprintf("%s-%02d", round.name, i), count, expected)
				queues[queue] = count
			}
			generationSeconds := time.Since(generateAt).Seconds()
			if len(expected) != round.count {
				t.Fatal(len(expected))
			}
			p := newRealPool(t, ctx, 256)
			waitFor(t, ctx, func() bool { return p.Status().Slots[0].Ready })
			cfg := DefaultDispatchConfig(round.name)
			cfg.Budget, cfg.SettlementBatch, cfg.StopWhenIdle = round.budget, round.settle, true
			dispatcher, err := NewDispatcher(New(dispatchDB), p, cfg)
			requireOK(t, err)
			before := dispatchDB.Stats()
			beforeSQL := lockMetrics(t, ctx, db)
			start := time.Now()
			stats, err := dispatcher.Run(ctx)
			elapsed := time.Since(start)
			requireOK(t, err)
			afterSQL := lockMetrics(t, ctx, db)
			after := dispatchDB.Stats()
			poolState := p.Status()
			if stats.Claimed != round.count || stats.Submitted != round.count || stats.Routed != round.count || stats.Published != round.count ||
				stats.Active != 0 || stats.Peak > round.budget || poolState.InFlight != 0 || stats.HandedOff != 0 || stats.ClaimUncertain != 0 || len(stats.Outcomes) != 1 {
				t.Fatalf("流水线对账 %+v %+v", stats, poolState)
			}
			var units, attempts, outboxes, unique, published, pending, claimed, observations int
			requireOK(t, db.QueryRowContext(ctx, `SELECT COUNT(DISTINCT u.id), COUNT(DISTINCT a.id),COUNT(o.message_id), COUNT(DISTINCT o.message_id),
 SUM(o.status='PUBLISHED'),SUM(o.status='PENDING'),SUM(o.status='CLAIMED'),SUM(p.outcome='ROUTED' AND p.decision='UPDATED')
 FROM execution_units u JOIN execution_attempts a ON a.id=u.current_attempt_id
 JOIN outbox_events o ON o.attempt_id=a.id JOIN outbox_publish_observations p ON p.message_id=o.message_id AND p.claim_generation=o.claim_generation
 WHERE a.executor_id LIKE ?`, "outbox-"+round.name+"-__").Scan(&units, &attempts, &outboxes, &unique, &published, &pending, &claimed, &observations))
			var totalRows int
			requireOK(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM outbox_events o JOIN execution_attempts a ON a.id=o.attempt_id WHERE a.executor_id LIKE ?", "outbox-"+round.name+"-__").Scan(&totalRows))
			if units != round.count || attempts != round.count || outboxes != round.count || unique != round.count || published != round.count ||
				observations != round.count || totalRows != round.count || pending != 0 || claimed != 0 {
				t.Fatal(units, attempts, outboxes, unique, published, pending, claimed, observations, totalRows)
			}
			auditQueues(t, ctx, ch, queues, expected)
			record := map[string]any{"round": round.name, "total": round.count, "published": published, "consumed_unique": len(expected), "units": units, "attempts": attempts, "outbox": outboxes,
				"missing": 0, "extra": 0, "duplicate": 0, "pending": pending, "claimed": claimed, "wall_seconds": elapsed.Seconds(),
				"durable_rate": float64(published) / elapsed.Seconds(), "generation_fixture_seconds": generationSeconds, "stats": stats, "pool_status": poolState,
				"budget": round.budget, "settlement_batch": round.settle, "db_pool_wait_count": after.WaitCount - before.WaitCount,
				"db_pool_wait_ms": (after.WaitDuration - before.WaitDuration).Milliseconds(), "mysql_before": beforeSQL, "mysql_after": afterSQL,
				"mysql": mysqlVersion, "isolation": isolation, "redo_flush": redo, "binlog": binlog, "sync_binlog": syncBin, "queues": queues}
			payload, err := json.MarshalIndent(record, "", "  ")
			requireOK(t, err)
			requireOK(t, os.WriteFile(filepath.Join(os.Getenv("TASKMESH_DISPATCH_EVIDENCE"), round.name+".json"), payload, 0600))
			t.Logf("%s 持久完成 %d，%.1f/s，全链路峰值 %d，MQ 峰值 %d", round.name, published, float64(published)/elapsed.Seconds(), stats.Peak, poolState.Peak)
		})
	}
}

func waitFor(t *testing.T, ctx context.Context, check func() bool) {
	t.Helper()
	end := time.NewTimer(12 * time.Second)
	defer end.Stop()
	for !check() {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-end.C:
			t.Fatal("验证等待超时")
		case <-time.After(10 * time.Millisecond):
		}
	}
}

type settlementHook struct {
	*Store
	before func(context.Context) error
}

func (s settlementHook) SettleBatch(ctx context.Context, batch []Observation) ([]Verdict, ClaimStats, error) {
	if err := s.before(ctx); err != nil {
		return nil, ClaimStats{}, err
	}
	return s.Store.SettleBatch(ctx, batch)
}

type preflightHook struct {
	*Store
	before func()
}

func (s preflightHook) SendWindows(ctx context.Context, k []Ownership) ([]time.Duration, error) {
	s.before()
	return s.Store.SendWindows(ctx, k)
}

func configReal(owner string, budget int) DispatchConfig {
	cfg := DefaultDispatchConfig(owner)
	cfg.Budget, cfg.ClaimBatch, cfg.ReceiptWorkers = budget, budget, budget
	cfg.SettlementBatch, cfg.StopWhenIdle = min(budget, 4), true
	return cfg
}

func runReal(t *testing.T, ctx context.Context, s DispatchStore, p DispatchPublisher, cfg DispatchConfig) DispatchStats {
	t.Helper()
	d, err := NewDispatcher(s, p, cfg)
	requireOK(t, err)
	stats, err := d.Run(ctx)
	requireOK(t, err)
	if stats.Active != 0 || stats.Peak > cfg.Budget {
		t.Fatal(stats)
	}
	return stats
}

func TestDispatchRealReturnAndStop(t *testing.T) {
	ctx, db, ch, _ := realDispatchFixture(t)
	_, err := broker.Declare(ch, "control")
	requireOK(t, err)
	p := newRealPool(t, ctx, 8)
	s := New(db)
	addRoute(t, ctx, db, nil, "return", 1, map[string]auditMessage{})
	stats := runReal(t, ctx, s, p, configReal("return", 8))
	if stats.Outcomes[ObservedUnroutable] != 1 || stats.Published != 0 || stats.Deferred != 1 {
		t.Fatal(stats)
	}
	var code uint16
	var due bool
	requireOK(t, db.QueryRowContext(ctx, `SELECT p.return_code,o.next_attempt_at>UTC_TIMESTAMP(6)
 FROM outbox_publish_observations p JOIN outbox_events o USING(message_id) WHERE p.owner='return'`).Scan(&code, &due))
	if code != 312 || !due {
		t.Fatal(code, due)
	}
	// 该条故障样本完成验证后停止其 Job，避免其退避跨用例。
	stopJob := func(job int64) error {
		_, err := jobstop.New(db).Cancel(ctx, job, "dispatcher-stop", "deterministic dispatcher stop")
		return err
	}
	_, err = db.ExecContext(ctx, `UPDATE jobs j JOIN execution_units u ON u.job_id=j.id
 JOIN execution_attempts a ON a.execution_unit_id=u.id SET j.status='CANCELLING',j.stop_reason='fixture' WHERE a.executor_id='outbox-return'`)
	requireOK(t, err)
	before := map[string]auditMessage{}
	job, queue := addRoute(t, ctx, db, ch, "stop-before", 1, before)
	stats = runReal(t, ctx, preflightHook{Store: s, before: func() { requireOK(t, stopJob(job)) }}, p, configReal("stop-before", 8))
	info, err := ch.QueueInspect(queue)
	requireOK(t, err)
	if stats.Submitted != 0 || stats.StateConflicts != 1 || info.Messages != 0 {
		t.Fatal(stats, info)
	}
	after := map[string]auditMessage{}
	job, queue = addRoute(t, ctx, db, ch, "stop-after", 1, after)
	stats = runReal(t, ctx, settlementHook{Store: s, before: func(context.Context) error { return stopJob(job) }}, p, configReal("stop-after", 8))
	if stats.Routed != 1 || stats.Published != 1 || stats.StateConflicts != 0 || stats.HandedOff != 0 {
		t.Fatal(stats)
	}
	var outcome, decision, status string
	requireOK(t, db.QueryRowContext(ctx, `SELECT p.outcome,p.decision,o.status FROM outbox_publish_observations p
 JOIN outbox_events o USING(message_id) WHERE p.owner='stop-after'`).Scan(&outcome, &decision, &status))
	if outcome != "ROUTED" || decision != "UPDATED" || status != "PUBLISHED" {
		t.Fatal(outcome, decision, status)
	}
	auditQueues(t, ctx, ch, map[string]int{queue: 1}, after)
	t.Log("真实 Return 312，T9 后发送前复核禁止投递，ROUTED 后 T9 保留 Broker 事实并允许合法 T6 PUBLISHED")
}

func TestDispatchRealDBFailureAndBackpressure(t *testing.T) {
	ctx, db, ch, cfg := realDispatchFixture(t)
	expected := map[string]auditMessage{}
	job, queue := addRoute(t, ctx, db, ch, "db-failure", 32, expected)
	t.Cleanup(func() {
		_, _ = db.ExecContext(ctx, "UPDATE jobs SET status='CANCELLING',stop_reason='fixture_cleanup' WHERE id=? AND stop_reason IS NULL", job)
	})
	cfg.MaxOpen, cfg.MaxIdle = 2, 2
	worker, err := mysql.Open(ctx, cfg)
	requireOK(t, err)
	defer worker.Close()
	s := New(worker)
	p := newRealPool(t, ctx, 8)
	entered := make(chan struct{})
	proceed := make(chan struct{})
	var first atomic.Bool
	gated := settlementHook{Store: s, before: func(ctx context.Context) error {
		if first.CompareAndSwap(false, true) {
			close(entered)
			select {
			case <-proceed:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}}
	d, err := NewDispatcher(gated, p, configReal("db-failure", 8))
	requireOK(t, err)
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan struct{})
	var stats DispatchStats
	var runErr error
	go func() { defer close(done); stats, runErr = d.Run(runCtx) }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	time.Sleep(60 * time.Millisecond)
	var held int
	requireOK(t, db.QueryRowContext(ctx, `SELECT COUNT(*) FROM outbox_events WHERE owner='db-failure' AND status='CLAIMED'`).Scan(&held))
	if held != 8 || p.Status().Slots[0].Writes != 8 {
		t.Fatal(held, p.Status())
	}
	// 暂停在实际 T6 之前，再用独立连接锁 Job 并中断等待中的真实 UPDATE 路径。
	block, err := db.BeginTx(ctx, nil)
	requireOK(t, err)
	defer block.Rollback()
	var ignored int64
	requireOK(t, block.QueryRowContext(ctx, "SELECT id FROM jobs WHERE id=? FOR UPDATE", job).Scan(&ignored))
	close(proceed)
	var connectionID int
	waitFor(t, ctx, func() bool {
		err := db.QueryRowContext(ctx, `SELECT ID FROM information_schema.PROCESSLIST
 WHERE ID<>CONNECTION_ID() AND INFO LIKE '%FROM jobs FORCE INDEX%FOR SHARE%' LIMIT 1`).Scan(&connectionID)
		if err == sql.ErrNoRows {
			return false
		}
		requireOK(t, err)
		return true
	})
	_, err = db.ExecContext(ctx, fmt.Sprintf("KILL CONNECTION %d", connectionID))
	requireOK(t, err)
	requireOK(t, block.Rollback())
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	requireOK(t, runErr)
	if stats.Peak != 8 || stats.SettlementErrors < 1 || stats.Published != 32 || stats.Active != 0 || stats.HandedOff != 0 {
		t.Fatal(stats)
	}
	auditQueues(t, ctx, ch, map[string]int{queue: 32}, expected)
	t.Logf("真实 MySQL T6 连接中断；暂停回写时认领和发送停在 8，恢复后全部持久对账。%+v", stats)
}

type outageStore struct {
	*Store
	claimCalls atomic.Int64
}

func (s *outageStore) ClaimBatch(ctx context.Context, owner string, n int, lease time.Duration) ([]Claim, ClaimStats, error) {
	s.claimCalls.Add(1)
	return s.Store.ClaimBatch(ctx, owner, n, lease)
}

func TestDispatchRealBrokerOutage(t *testing.T) {
	ctx, db, ch, _ := realDispatchFixture(t)
	expected := map[string]auditMessage{}
	_, queue := addRoute(t, ctx, db, ch, "broker-outage", 6, expected)
	container := os.Getenv("TASKMESH_DISPATCH_BROKER")
	docker := func(action string) error {
		output, err := exec.CommandContext(ctx, "docker", action, container).CombinedOutput()
		if err != nil {
			return fmt.Errorf("%s: %w", output, err)
		}
		return nil
	}
	requireOK(t, docker("stop"))
	defer func() { _ = docker("start") }()
	p := newRealPool(t, ctx, 8)
	waitFor(t, ctx, func() bool { return p.Status().DialAttempts[0] > 0 })
	cfg := configReal("broker-outage", 8)
	counting := &outageStore{Store: New(db)}
	d, err := NewDispatcher(counting, p, cfg)
	requireOK(t, err)
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan struct{})
	var stats DispatchStats
	var runErr error
	go func() { defer close(done); stats, runErr = d.Run(runCtx) }()
	beforeG := runtime.NumGoroutine()
	outageStart := time.Now()
	time.Sleep(1500 * time.Millisecond)
	observedG := runtime.NumGoroutine()
	outageElapsed := time.Since(outageStart)
	var pending int
	requireOK(t, db.QueryRowContext(ctx, `SELECT COUNT(*) FROM outbox_events o JOIN execution_attempts a ON a.id=o.attempt_id WHERE a.executor_id='outbox-broker-outage' AND o.status='PENDING' AND claim_generation=0`).Scan(&pending))
	offline := p.Status()
	if counting.claimCalls.Load() != 0 || pending != 6 || offline.Slots[0].Writes != 0 || offline.InFlight != 0 {
		t.Fatal(pending, p.Status())
	}
	requireOK(t, docker("start"))
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	requireOK(t, runErr)
	if stats.Published != 6 || stats.Active != 0 {
		t.Fatal(stats)
	}
	fresh, err := broker.Dial(ctx, 3*time.Second)
	requireOK(t, err)
	defer fresh.CloseDeadline(time.Now().Add(time.Second))
	freshChannel, err := fresh.Channel()
	requireOK(t, err)
	auditQueues(t, ctx, freshChannel, map[string]int{queue: 6}, expected)
	t.Logf("真实 RabbitMQ 停机观测 %.3fs，认领和发送为 0；恢复后 6 条完成", outageElapsed.Seconds())
	if strings.HasPrefix(container, "tm-stage4-wp3-") {
		writeWP3(t, "f6", map[string]any{"offline_seconds": outageElapsed.Seconds(), "claim_sql_during_outage": 0, "pending": pending, "pool_offline": offline, "goroutines_start": beforeG, "goroutines_offline": observedG, "after": stats})
	}
}

func TestDispatchRealMixedAndPartial(t *testing.T) {
	ctx, db, _, _ := realDispatchFixture(t)
	s := New(db)
	oldJobs := []int64{}
	fixture := func(key string, n int) map[string]auditMessage {
		out := map[string]auditMessage{}
		job, _ := addRoute(t, ctx, db, nil, key, n, out)
		oldJobs = append(oldJobs, job)
		return out
	}
	change := func(query string, args ...any) {
		_, err := db.ExecContext(ctx, query, args...)
		requireOK(t, err)
	}
	for _, c := range []struct{ key, query string }{
		{"mix-stopped", "UPDATE jobs j JOIN execution_units u ON u.job_id=j.id JOIN execution_attempts a ON a.execution_unit_id=u.id JOIN outbox_events o ON o.attempt_id=a.id SET j.status='CANCELLING',j.stop_reason='fixture' WHERE o.message_id=?"},
		{"mix-revoked", "UPDATE execution_attempts a JOIN outbox_events o ON o.attempt_id=a.id SET a.status='REVOKED' WHERE o.message_id=?"},
		{"mix-old-epoch", "UPDATE executor_nodes n JOIN execution_attempts a ON a.executor_id=n.id JOIN outbox_events o ON o.attempt_id=a.id SET n.session_epoch=2 WHERE o.message_id=?"},
		{"mix-future", "UPDATE outbox_events SET next_attempt_at=UTC_TIMESTAMP(6)+INTERVAL 1 HOUR WHERE message_id=?"},
		{"mix-void", "UPDATE outbox_events SET status='VOID' WHERE message_id=?"},
		{"mix-expired", "UPDATE outbox_events SET status='CLAIMED',owner='old',claim_generation=2,lease_until=UTC_TIMESTAMP(6) WHERE message_id=?"},
	} {
		for id := range fixture(c.key, 1) {
			change(c.query, id)
		}
	}
	good := fixture("mix-valid", 2)
	claims, _, err := s.ClaimBatch(ctx, "mixed", 3, time.Minute)
	requireOK(t, err)
	if len(claims) != 3 {
		t.Fatalf("失格样本干扰认领：%d", len(claims))
	}
	batch := make([]Observation, len(claims))
	oldIndex := -1
	for i, c := range claims {
		if _, ok := good[c.MessageID]; !ok {
			if c.Generation != 3 {
				t.Fatal(c)
			}
			oldIndex = i
			// 同一个 Owner 已换代。旧结果只能进入观察表。
			change("UPDATE outbox_events SET claim_generation=claim_generation+1 WHERE message_id=?", c.MessageID)
		}
		batch[i] = Observation{Ownership: c.Ownership, Outcome: ObservedRouted, Reason: "fixture"}
	}
	if oldIndex < 0 {
		t.Fatal("未接管过期认领")
	}
	results, stats, err := s.SettleBatch(ctx, batch)
	requireOK(t, err)
	if stats.Commits != 1 || len(results) != 3 {
		t.Fatal(stats, results)
	}
	for i, v := range results {
		want := Updated
		if i == oldIndex {
			want = OwnershipLost
		}
		if v.Decision != want || !v.Persisted {
			t.Fatal(i, v, want)
		}
	}
	audit, err := s.ResolveBatch(ctx, batch)
	requireOK(t, err)
	for i, v := range audit {
		if v != results[i] {
			t.Fatal(audit, results)
		}
	}
	again, _, err := s.SettleBatch(ctx, batch)
	requireOK(t, err)
	for i, v := range again {
		if v.Decision != AlreadySettled || v.Original != results[i].Decision || !v.Persisted {
			t.Fatal(again)
		}
	}
	var owner, status string
	var generation int64
	requireOK(t, db.QueryRowContext(ctx, "SELECT owner,status,claim_generation FROM outbox_events WHERE message_id=?", batch[oldIndex].MessageID).Scan(&owner, &status, &generation))
	if generation != 4 || owner != "mixed" || status != "CLAIMED" {
		t.Fatal(owner, status, generation)
	}
	for i, c := range batch {
		if i == oldIndex {
			continue
		}
		// 模拟 WP1 单条 T6 已完成而没有 WP2 观察记录的历史形态。
		change("DELETE FROM outbox_publish_observations WHERE message_id=? AND claim_generation=?", c.MessageID, c.Generation)
		terminal, _, err := s.SettleBatch(ctx, []Observation{c})
		requireOK(t, err)
		if terminal[0].Decision != AlreadyTerminal || !terminal[0].Persisted {
			t.Fatal(terminal)
		}
		break
	}
	for _, job := range oldJobs {
		change("UPDATE jobs SET status='CANCELLING',stop_reason='fixture' WHERE id=?", job)
	}
	t.Log("混合扫描越过停止、撤销、错 epoch、未来重试及终态；一批两个成功，旧代次只记录观察，主库重读与回放一致")
}

func TestDispatchRealCancel(t *testing.T) {
	ctx, db, ch, _ := realDispatchFixture(t)
	expected := map[string]auditMessage{}
	_, queue := addRoute(t, ctx, db, ch, "cancel", 2, expected)
	p := newRealPool(t, ctx, 8)
	started := make(chan struct{})
	unblock := make(chan struct{})
	var once sync.Once
	hook := settlementHook{Store: New(db), before: func(ctx context.Context) error {
		once.Do(func() { close(started) })
		select {
		case <-unblock:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}}
	run, cancel := context.WithCancel(ctx)
	defer cancel()
	cfg := configReal("real-cancel", 8)
	d, err := NewDispatcher(hook, p, cfg)
	requireOK(t, err)
	done := make(chan struct{})
	var stats DispatchStats
	var runErr error
	go func() { defer close(done); stats, runErr = d.Run(run) }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	cancel()
	close(unblock)
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if !errors.Is(runErr, context.Canceled) || stats.Published != 2 || stats.Active != 0 || stats.HandedOff != 0 {
		t.Fatal(stats, runErr)
	}
	auditQueues(t, ctx, ch, map[string]int{queue: 2}, expected)
	t.Log("真实流水线 Context 取消后已接纳收据排空并持久回写")
}
