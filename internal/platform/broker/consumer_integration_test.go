package broker

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	taskgen "github.com/gemhr/TaskMesh/internal/controller/generation"
	"github.com/gemhr/TaskMesh/internal/platform/journal"
	amqp "github.com/rabbitmq/amqp091-go"
)

func consumerFixture(t *testing.T) (context.Context, *amqp.Channel, string, string) {
	t.Helper()
	c := os.Getenv("TASKMESH_CONSUMER_BROKER")
	dir := os.Getenv("TASKMESH_CONSUMER_EVIDENCE")
	if (!strings.HasPrefix(c, "tm-stage5-wp2-") && !strings.HasPrefix(c, "tm-stage5-wp3-")) || dir == "" {
		t.Skip("需要 WP2 隔离 RabbitMQ")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	t.Cleanup(cancel)
	conn, err := Dial(ctx, 3*time.Second)
	consumerMust(t, err)
	t.Cleanup(func() { _ = conn.CloseDeadline(time.Now().Add(time.Second)) })
	ch, err := conn.Channel()
	consumerMust(t, err)
	return ctx, ch, c, dir
}

func consumerMust(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func consumerInputs(id string, n, repeat int, epoch int64) ([]PublishRequest, map[string]journal.Input) {
	unique := n - n*repeat/100
	requests := make([]PublishRequest, 0, n)
	expected := make(map[string]journal.Input, unique)
	repeats := make([]PublishRequest, 0, n-unique)
	for i := range unique {
		key := fmt.Sprintf("execute-%d", i+1)
		body, _ := json.Marshal(taskgen.Envelope{Version: 1, Kind: "EXECUTE", MessageID: key, UnitID: int64(100 + i), AttemptID: int64(i + 1), ExecutorID: id, Epoch: epoch, ManifestID: 1,
			Digest: fmt.Sprintf("%x", sha256.Sum256([]byte("consumer-fixture"))), PlanKey: i})
		expected[key] = journal.Input{MessageID: key, Body: body}
		r := PublishRequest{MessageID: key, RoutingKey: id, Exchange: Exchange, Body: body}
		requests = append(requests, r)
		if repeat == 50 || repeat == 10 && i%9 == 8 {
			repeats = append(repeats, r)
		}
	}
	requests = append(requests, repeats...)
	for len(requests) < n {
		requests = append(requests, requests[0])
	}
	return requests, expected
}

func publishConsumers(t *testing.T, ctx context.Context, in []PublishRequest) {
	t.Helper()
	p, err := NewPublishPool(ctx, PoolConfig{Connections: 1, Channels: 1, Window: 256, GlobalWindow: 256, ConfirmTimeout: 5 * time.Second, IOTimeout: 3 * time.Second})
	consumerMust(t, err)
	defer p.Close(ctx)
	consumerWait(t, ctx, func() bool { return p.Status().Slots[0].Ready })
	pending := make([]<-chan PublishResult, 256)
	check := func(ch <-chan PublishResult) {
		select {
		case r := <-ch:
			if r.Status != Routed {
				t.Fatalf("发布 %+v", r)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	for i, r := range in {
		slot := i % len(pending)
		if pending[slot] != nil {
			check(pending[slot])
		}
		pending[slot], err = p.Submit(ctx, r)
		consumerMust(t, err)
	}
	for _, r := range pending {
		if r != nil {
			check(r)
		}
	}
}

func consumerWait(t *testing.T, ctx context.Context, done func() bool) {
	t.Helper()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for !done() {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-tick.C:
		}
	}
}

func receiverFixture(t *testing.T, ctx context.Context, dir, id string) *journal.Receiver {
	t.Helper()
	r, err := journal.OpenReceiver(ctx, journal.Config{Path: filepath.Join(dir, id+".sqlite"), ExecutorID: id, BusyTimeout: 100 * time.Millisecond})
	consumerMust(t, err)
	t.Cleanup(func() { _ = r.Close() })
	return r
}

func runConsumer(t *testing.T, ctx context.Context, r ReceiptJournal, id string, epoch int64, cfg ConsumerConfig) (*Consumer, context.CancelFunc, <-chan error) {
	t.Helper()
	c, err := NewConsumer(r, ConsumerSession{id, r.VolumeID(), epoch}, cfg)
	consumerMust(t, err)
	run, cancel := context.WithCancel(ctx)
	t.Cleanup(cancel)
	done := make(chan error, 1)
	go func() { done <- c.Run(run) }()
	return c, cancel, done
}

func awaitConsumer(t *testing.T, ctx context.Context, done <-chan error) error {
	t.Helper()
	select {
	case e := <-done:
		return e
	case <-ctx.Done():
		t.Fatal(ctx.Err())
		return ctx.Err()
	}
}
func queueFacts(t *testing.T, ctx context.Context, container, queue string) (int, int, string) {
	t.Helper()
	b, err := exec.CommandContext(ctx, "docker", "exec", container, "rabbitmqctl", "-q", "list_queues", "name", "messages_ready", "messages_unacknowledged", "arguments", "policy", "type", "--no-table-headers").CombinedOutput()
	if err != nil {
		t.Fatalf("队列查询 %s %v", b, err)
	}
	for _, line := range strings.Split(string(b), "\n") {
		if strings.HasPrefix(line, queue+"\t") {
			var name string
			var ready, unacked int
			_, err := fmt.Sscan(line, &name, &ready, &unacked)
			consumerMust(t, err)
			return ready, unacked, line
		}
	}
	t.Fatalf("未找到队列 %s: %s", queue, b)
	return -1, -1, ""
}

func waitQueueFacts(t *testing.T, ctx context.Context, container, queue string, wantReady, wantUnacked int) string {
	t.Helper()
	local, cancel := context.WithTimeout(ctx, 16*time.Second)
	defer cancel()
	for {
		ready, unacked, line := queueFacts(t, local, container, queue)
		if ready == wantReady && unacked == wantUnacked {
			return line
		}
		select {
		case <-local.Done():
			t.Fatalf("队列观测 %s，预期 %d/%d", line, wantReady, wantUnacked)
		case <-time.After(250 * time.Millisecond):
		}
	}
}

func auditConsumer(t *testing.T, ctx context.Context, r *journal.Receiver, epoch int64, expected map[string]journal.Input) {
	t.Helper()
	after := int64(0)
	seen := map[string]bool{}
	for {
		rows, err := r.Pending(ctx, epoch, after, 128)
		consumerMust(t, err)
		if len(rows) == 0 {
			break
		}
		for _, x := range rows {
			id := x.Envelope.MessageID
			want, ok := expected[id]
			if !ok || seen[id] || !bytes.Equal(x.Body, want.Body) {
				t.Fatal(id, ok)
			}
			seen[id] = true
			after = x.Seq
		}
	}
	if len(seen) != len(expected) {
		t.Fatalf("SQLite 对账 %d，预期 %d", len(seen), len(expected))
	}
}

func consumerEvidence(t *testing.T, dir, name string, x any) {
	t.Helper()
	body, err := json.MarshalIndent(x, "", "  ")
	consumerMust(t, err)
	consumerMust(t, os.WriteFile(filepath.Join(dir, name+".json"), body, 0600))
}

func TestConsumerRealSingleActiveHandoff(t *testing.T) {
	ctx, ch, container, dir := consumerFixture(t)
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	const id = "stage5-single-active"
	queue, err := Declare(ch, id)
	consumerMust(t, err)
	r := receiverFixture(t, ctx, dir, id)
	requests, expected := consumerInputs(id, 3, 0, 1)
	cfg := DefaultConsumerConfig()
	primary, stopPrimary, primaryDone := runConsumer(t, ctx, r, id, 1, cfg)
	consumerWait(t, ctx, func() bool { return primary.Status().Ready })
	publishConsumers(t, ctx, requests[:1])
	consumerWait(t, ctx, func() bool { return primary.Status().AckCalls == 1 })

	// 同一合法会话、同一绑定卷，两个受控订阅验证 Broker 单活。
	standby, stopStandby, standbyDone := runConsumer(t, ctx, r, id, 1, cfg)
	consumerWait(t, ctx, func() bool { return standby.Status().Ready })
	publishConsumers(t, ctx, requests[1:2])
	consumerWait(t, ctx, func() bool { return primary.Status().AckCalls == 2 || standby.Status().Delivered > 0 })
	beforePrimary, beforeStandby := primary.Status(), standby.Status()
	if beforePrimary.Delivered != 2 || beforePrimary.AckCalls != 2 || beforeStandby.Delivered != 0 {
		t.Fatalf("单活期间的 delivery 分配错误: primary=%+v standby=%+v", beforePrimary, beforeStandby)
	}
	stopPrimary()
	consumerMust(t, awaitConsumer(t, ctx, primaryDone))
	publishConsumers(t, ctx, requests[2:])
	consumerWait(t, ctx, func() bool { return standby.Status().AckCalls == 1 })
	stopStandby()
	consumerMust(t, awaitConsumer(t, ctx, standbyDone))
	auditConsumer(t, ctx, r, 1, expected)
	facts := waitQueueFacts(t, ctx, container, queue, 0, 0)
	consumerEvidence(t, dir, "single-active-handoff", map[string]any{
		"primary_before_exit": beforePrimary, "standby_before_handoff": beforeStandby,
		"standby_after_handoff": standby.Status(), "queue": facts, "volume_id": r.VolumeID(),
	})
}

func TestConsumerCapacity(t *testing.T) {
	ctx, ch, container, dir := consumerFixture(t)
	for _, x := range []struct {
		name                       string
		n, prefetch, batch, repeat int
	}{
		{"small", 1000, 128, 64, 0}, {"baseline", 10000, 128, 64, 0}, {"window256", 10000, 256, 128, 0}, {"duplicate10", 10000, 128, 64, 10}, {"duplicate50", 10000, 128, 64, 50},
	} {
		t.Run(x.name, func(t *testing.T) {
			id := "wp2-" + x.name
			queue, err := Declare(ch, id)
			consumerMust(t, err)
			requests, expected := consumerInputs(id, x.n, x.repeat, 1)
			publishConsumers(t, ctx, requests)
			r := receiverFixture(t, ctx, dir, id)
			cfg := DefaultConsumerConfig()
			cfg.Prefetch, cfg.Batch = x.prefetch, x.batch
			start := time.Now()
			c, cancel, done := runConsumer(t, ctx, r, id, 1, cfg)
			consumerWait(t, ctx, func() bool { return c.ackProgress() >= x.n })
			elapsed := time.Since(start)
			cancel()
			consumerMust(t, awaitConsumer(t, ctx, done))
			st := c.Status()
			if st.AckCalls != x.n || st.Delivered != x.n || st.Stored != len(expected) || st.Duplicates != x.n-len(expected) || st.AckErrors != 0 {
				t.Fatal(st)
			}
			ready, unacked, facts := queueFacts(t, ctx, container, queue)
			if ready != 0 || unacked != 0 {
				t.Fatal(ready, unacked)
			}
			auditConsumer(t, ctx, r, 1, expected)
			size := func(path string) int64 {
				s, e := os.Stat(path)
				if e != nil {
					return 0
				}
				return s.Size()
			}
			db := filepath.Join(dir, id+".sqlite")
			consumerEvidence(t, dir, x.name, map[string]any{"total": x.n, "unique": len(expected), "runtime_s": elapsed.Seconds(), "unique_rate": float64(len(expected)) / elapsed.Seconds(),
				"input_rate": float64(x.n) / elapsed.Seconds(), "stats": st, "prefetch": cfg.Prefetch, "batch": cfg.Batch, "batch_wait": cfg.BatchWait,
				"queue": facts, "db_bytes": size(db), "wal_bytes": size(db + "-wal"), "resource_cpu_disk": "NOT_MEASURED", "audit": true})
			t.Logf("%s %.1f 唯一/s，Deliveries %d，ACK %d，重复 %d", x.name, float64(len(expected))/elapsed.Seconds(), st.Delivered, st.AckCalls, st.Duplicates)
		})
	}
}

func TestConsumerRealPauses(t *testing.T) {
	ctx, ch, container, dir := consumerFixture(t)
	for _, x := range []struct {
		name  string
		epoch int64
		want  string
		count int
	}{
		{"old", 1, "NEEDS_RECONCILE", 8}, {"future", 3, "FUTURE_EPOCH", 1}, {"invalid", 2, "INVALID", 1}, {"oversize", 2, "oversize_body", 1}, {"binding", 2, "INVALID", 1}, {"outer-id", 2, "INVALID", 1}, {"version", 2, "INVALID", 1}, {"conflict", 2, "CONFLICT", 1},
	} {
		t.Run(x.name, func(t *testing.T) {
			id := "wp2-pause-" + x.name
			queue, err := Declare(ch, id)
			consumerMust(t, err)
			requests, expected := consumerInputs(id, x.count, 0, x.epoch)
			r := receiverFixture(t, ctx, dir, id)
			switch x.name {
			case "invalid":
				requests[0].Body = []byte("invalid")
			case "oversize":
				requests[0].Body = bytes.Repeat([]byte("x"), journal.MaxBodyBytes+1)
			case "binding":
				requests[0].Body = bytes.Replace(requests[0].Body, []byte(id), []byte("wrong-executor"), 1)
			case "outer-id":
				requests[0].MessageID = "execute-9"
			case "version":
				requests[0].Body = bytes.Replace(requests[0].Body, []byte(`"protocol_version":1`), []byte(`"protocol_version":7`), 1)
			case "conflict":
				_, err = r.Receive(ctx, 2, expected["execute-1"])
				consumerMust(t, err)
				requests[0].Body = bytes.Replace(requests[0].Body, []byte(`"plan_key":0`), []byte(`"plan_key":1`), 1)
			}
			publishConsumers(t, ctx, requests)
			cfg := DefaultConsumerConfig()
			cfg.Prefetch, cfg.Batch = 8, 8
			c, _, done := runConsumer(t, ctx, r, id, 2, cfg)
			err = awaitConsumer(t, ctx, done)
			var paused *PauseError
			if !errors.As(err, &paused) || paused.Reason != x.want {
				t.Fatal(err)
			}
			s := c.Status()
			if s.AckCalls != 0 || s.Requeued != x.count || s.ConnectionGeneration != 1 || s.ChannelGeneration != 1 {
				t.Fatal(s)
			}
			facts := waitQueueFacts(t, ctx, container, queue, x.count, 0)
			if x.name == "old" {
				auditConsumer(t, ctx, r, 1, expected)
				auditConsumer(t, ctx, r, 2, nil)
				// 显式提供与消息相符的隔离测试会话，模拟外部已合法重新取得会话。
				valid, cancel, done := runConsumer(t, ctx, r, id, 1, cfg)
				consumerWait(t, ctx, func() bool { return valid.ackProgress() == x.count })
				cancel()
				consumerMust(t, awaitConsumer(t, ctx, done))
				if z := valid.Status(); z.Duplicates != x.count || z.Redelivered != x.count {
					t.Fatal(z)
				}
			}
			if x.name == "conflict" {
				auditConsumer(t, ctx, r, 2, expected)
			}
			consumerEvidence(t, dir, "pause-"+x.name, map[string]any{"status": s, "reason": paused.Reason, "queue_after_pause": facts})
		})
	}
}

type gatedReceiptJournal struct {
	*journal.Receiver
	committed chan struct{}
	release   chan struct{}
	used      atomic.Bool
}

func (g *gatedReceiptJournal) ReceiveBatch(ctx context.Context, epoch int64, in []journal.Input) ([]journal.Result, journal.BatchStats, error) {
	out, stats, err := g.Receiver.ReceiveBatch(ctx, epoch, in)
	if err == nil && g.used.CompareAndSwap(false, true) {
		close(g.committed)
		select {
		case <-g.release:
		case <-ctx.Done():
			return nil, stats, ctx.Err()
		}
	}
	return out, stats, err
}

func TestConsumerRealRecovery(t *testing.T) {
	ctx, ch, container, dir := consumerFixture(t)
	for _, mode := range []string{"channel", "connection", "force", "graceful"} {
		t.Run(mode, func(t *testing.T) {
			id := "wp2-recover-" + mode
			queue, err := Declare(ch, id)
			consumerMust(t, err)
			in, want := consumerInputs(id, 1, 0, 1)
			r := receiverFixture(t, ctx, dir, id)
			gate := &gatedReceiptJournal{Receiver: r, committed: make(chan struct{}), release: make(chan struct{})}
			cfg := DefaultConsumerConfig()
			if mode == "force" {
				cfg.DrainTimeout = 100 * time.Millisecond
			}
			c, err := NewConsumer(gate, ConsumerSession{id, r.VolumeID(), 1}, cfg)
			consumerMust(t, err)
			captured := make(chan *amqp.Channel, 8)
			c.channelOpened = func(ch *amqp.Channel) { captured <- ch }
			run, cancel := context.WithCancel(ctx)
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- c.Run(run) }()
			var initial *amqp.Channel
			select {
			case initial = <-captured:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			publishConsumers(t, ctx, in)
			select {
			case <-gate.committed:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			waitQueueFacts(t, ctx, container, queue, 0, 1)
			if c.ackProgress() != 0 {
				t.Fatal(c.Status())
			}
			switch mode {
			case "channel":
				consumerMust(t, initial.Close())
			case "connection":
				raw, err := exec.CommandContext(ctx, "docker", "exec", container, "rabbitmqctl", "-q", "list_channels", "connection", "consumer_count", "--no-table-headers").CombinedOutput()
				consumerMust(t, err)
				var pid string
				for _, line := range strings.Split(string(raw), "\n") {
					fields := strings.Fields(line)
					if len(fields) == 2 && fields[1] == "1" {
						pid = fields[0]
						break
					}
				}
				if pid == "" {
					t.Fatalf("找不到消费连接 %s", raw)
				}
				raw, err = exec.CommandContext(ctx, "docker", "exec", container, "rabbitmqctl", "close_connection", pid, "wp2-test").CombinedOutput()
				if err != nil {
					t.Fatalf("%s %v", raw, err)
				}
				consumerWait(t, ctx, initial.IsClosed)
			case "force", "graceful":
				cancel()
			}
			if mode == "force" {
				var paused *PauseError
				err = awaitConsumer(t, ctx, done)
				if !errors.As(err, &paused) || paused.Reason != "drain_timeout" || c.ackProgress() != 0 {
					t.Fatal(err, c.Status())
				}
				consumerMust(t, r.Close())
				r = receiverFixture(t, ctx, dir, id)
				next, stop, nextDone := runConsumer(t, ctx, r, id, 1, DefaultConsumerConfig())
				consumerWait(t, ctx, func() bool { return next.ackProgress() == 1 })
				stop()
				consumerMust(t, awaitConsumer(t, ctx, nextDone))
				if next.Status().Duplicates != 1 || next.Status().Redelivered != 1 {
					t.Fatal(next.Status())
				}
				consumerEvidence(t, dir, "recover-"+mode, map[string]any{"before": c.Status(), "after": next.Status()})
			} else {
				close(gate.release)
				consumerWait(t, ctx, func() bool { return c.ackProgress() == 1 })
				cancel()
				consumerMust(t, awaitConsumer(t, ctx, done))
				status := c.Status()
				if mode == "channel" && (status.ConnectionGeneration != 1 || status.ChannelGeneration != 2 || status.Duplicates != 1) {
					t.Fatal(status)
				}
				if mode == "connection" && (status.ConnectionGeneration != 2 || status.ChannelGeneration != 2 || status.Duplicates != 1) {
					t.Fatal(status)
				}
				if mode == "graceful" && (status.ChannelGeneration != 1 || status.Redelivered != 0) {
					t.Fatal(status)
				}
				consumerEvidence(t, dir, "recover-"+mode, status)
			}
			waitQueueFacts(t, ctx, container, queue, 0, 0)
			auditConsumer(t, ctx, r, 1, want)
		})
	}
}

func TestConsumerRealBusy(t *testing.T) {
	ctx, ch, container, dir := consumerFixture(t)
	id := "wp2-busy"
	queue, err := Declare(ch, id)
	consumerMust(t, err)
	requests, want := consumerInputs(id, 16, 0, 1)
	publishConsumers(t, ctx, requests)
	r := receiverFixture(t, ctx, dir, id)
	other, err := journal.Open(ctx, filepath.Join(dir, id+".sqlite"))
	consumerMust(t, err)
	defer other.Close()
	holder, err := other.BeginTx(ctx, nil)
	consumerMust(t, err)
	defer holder.Rollback()
	_, err = holder.Exec("UPDATE journal_identity SET volume_id=volume_id")
	consumerMust(t, err)
	cfg := DefaultConsumerConfig()
	cfg.Prefetch, cfg.Batch = 8, 8
	c, _, done := runConsumer(t, ctx, r, id, 1, cfg)
	err = awaitConsumer(t, ctx, done)
	var paused *PauseError
	if !errors.As(err, &paused) || paused.Reason != "journal_unavailable" || !errors.Is(err, journal.ErrBusy) {
		t.Fatal(err)
	}
	before := c.Status()
	if before.AckCalls != 0 || before.Requeued != 8 || before.PeakBatch != 8 || before.Busy != 3 || before.StorageRetries != 2 {
		t.Fatal(before)
	}
	facts := waitQueueFacts(t, ctx, container, queue, 16, 0)
	consumerMust(t, holder.Rollback())
	next, stop, done := runConsumer(t, ctx, r, id, 1, cfg)
	consumerWait(t, ctx, func() bool { return next.ackProgress() == 16 })
	stop()
	consumerMust(t, awaitConsumer(t, ctx, done))
	auditConsumer(t, ctx, r, 1, want)
	consumerEvidence(t, dir, "busy", map[string]any{"paused": before, "facts": facts, "recovered": next.Status()})
}

func TestConsumerRealMixedEpoch(t *testing.T) {
	ctx, ch, container, dir := consumerFixture(t)
	id := "wp2-mixed"
	queue, err := Declare(ch, id)
	consumerMust(t, err)
	fresh, expected := consumerInputs(id, 1, 0, 2)
	old, oldExpected := consumerInputs(id, 2, 0, 1)
	// 先等待本组 Confirm，不把同 ID 的多次发布同时放入同一发布窗口。
	publishConsumers(t, ctx, []PublishRequest{fresh[0], old[1]})
	publishConsumers(t, ctx, []PublishRequest{old[1]})
	r := receiverFixture(t, ctx, dir, id)
	cfg := DefaultConsumerConfig()
	cfg.BatchWait = 20 * time.Millisecond
	c, _, done := runConsumer(t, ctx, r, id, 2, cfg)
	var pause *PauseError
	if err = awaitConsumer(t, ctx, done); !errors.As(err, &pause) || pause.Reason != "NEEDS_RECONCILE" {
		t.Fatal(err)
	}
	st := c.Status()
	if st.AckCalls != 1 || st.Stored != 1 || st.Requeued != 2 {
		t.Fatal(st)
	}
	waitQueueFacts(t, ctx, container, queue, 2, 0)
	delete(oldExpected, "execute-1")
	auditConsumer(t, ctx, r, 2, expected)
	auditConsumer(t, ctx, r, 1, oldExpected)
	consumerEvidence(t, dir, "mixed-epoch", st)
}

func TestConsumerSessionConfig(t *testing.T) {
	ctx := context.Background()
	r, err := journal.OpenReceiver(ctx, journal.Config{Path: filepath.Join(t.TempDir(), "journal.sqlite"), ExecutorID: "test-node"})
	consumerMust(t, err)
	defer r.Close()
	session := ConsumerSession{ExecutorID: r.ExecutorID(), VolumeID: r.VolumeID(), Epoch: 1}
	cfg := DefaultConsumerConfig()
	c, err := NewConsumer(r, session, cfg)
	consumerMust(t, err)
	run, cancel := context.WithCancel(ctx)
	cancel()
	consumerMust(t, c.Run(run))
	if c.Status().Ready || c.Status().ConnectionGeneration != 0 {
		t.Fatal(c.Status())
	}
	session.VolumeID = "wrong"
	if _, err = NewConsumer(r, session, cfg); err == nil {
		t.Fatal("错误卷获准消费")
	}
	session.VolumeID = r.VolumeID()
	session.Epoch = 0
	if _, err = NewConsumer(r, session, cfg); err == nil {
		t.Fatal("无中心代次仍获准消费")
	}
}
