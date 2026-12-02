package broker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

var recoveryTestConfig = RecoveryConfig{Window: 8, ConfirmTimeout: 3 * time.Second, IOTimeout: 2 * time.Second}

func awaitState(t *testing.T, ctx context.Context, m *PublisherManager, predicate func(RecoveryStatus) bool) RecoveryStatus {
	t.Helper()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		state := m.Status()
		if predicate(state) {
			return state
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
			t.Fatalf("等待管理器状态: %+v %v", state, ctx.Err())
		}
	}
}

func shutdownManager(t *testing.T, m *PublisherManager) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 7*time.Second)
	defer cancel()
	if err := m.Close(ctx); err != nil {
		t.Error(err)
	}
}

func managedResult(t *testing.T, ctx context.Context, m *PublisherManager, r PublishRequest) PublishResult {
	t.Helper()
	receipt, err := m.Submit(ctx, r)
	if err != nil {
		t.Fatal(err)
	}
	return result(t, receipt)
}

func auditIDs(t *testing.T, ctx context.Context, ch *amqp.Channel, queue string, ids ...string) {
	t.Helper()
	q, err := ch.QueueInspect(queue)
	if err != nil {
		t.Fatal(err)
	}
	if q.Messages != len(ids) {
		t.Fatalf("队列 %s 实际 %d，预期 %d", queue, q.Messages, len(ids))
	}
	deliveries, err := ch.Consume(queue, "audit", false, false, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range ids {
		select {
		case d, ok := <-deliveries:
			if !ok || d.MessageId != id || d.DeliveryMode != amqp.Persistent {
				t.Fatalf("收到 %q，预期 %q", d.MessageId, id)
			}
			if err = d.Ack(false); err != nil {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if err = ch.Cancel("audit", false); err != nil {
		t.Fatal(err)
	}
	q, err = ch.QueueInspect(queue)
	if err != nil || q.Messages != 0 {
		t.Fatalf("ACK 后 ready=%d: %v", q.Messages, err)
	}
	t.Logf("Broker 消费对账并手动 ACK：%v，重复或额外 0", ids)
}

func fixtureQueue(t *testing.T, ctx context.Context, route string) (*amqp.Connection, *amqp.Channel, string) {
	t.Helper()
	conn, err := Dial(ctx, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.CloseDeadline(time.Now().Add(time.Second)) })
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	queue, err := Declare(ch, route)
	if err != nil {
		t.Fatal(err)
	}
	return conn, ch, queue
}

func TestRecoveryBrokerFaults(t *testing.T) {
	container := os.Getenv("TASKMESH_WP2_BROKER")
	if os.Getenv("TASKMESH_RABBIT_INTEGRATION") != "1" || !(strings.HasPrefix(container, "tm-stage3-wp2-") || strings.HasPrefix(container, "tm-stage3-wp3-")) {
		t.Skip("需要 WP2 独立 Broker")
	}
	t.Run("channel", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
		defer cancel()
		const route = "wp2-channel"
		_, audit, queue := fixtureQueue(t, ctx, route)
		m, err := NewPublisherManager(ctx, recoveryTestConfig)
		if err != nil {
			t.Fatal(err)
		}
		defer shutdownManager(t, m)
		first := awaitState(t, ctx, m, func(s RecoveryStatus) bool { return s.Ready })
		req := request(route, "f1-stable")
		req.Exchange = Exchange + "-missing"
		invalid := managedResult(t, ctx, m, req)
		var protocol *amqp.Error
		if invalid.Status != Unknown || invalid.Sequence != 1 || !errors.As(invalid.Err, &protocol) || protocol.Code != 404 {
			t.Fatal(invalid)
		}
		next := awaitState(t, ctx, m, func(s RecoveryStatus) bool { return s.Ready && s.ChannelGeneration != first.ChannelGeneration })
		req.Exchange = Exchange
		valid := managedResult(t, ctx, m, req)
		if next.ConnectionGeneration != first.ConnectionGeneration || next.DialAttempts != first.DialAttempts ||
			valid.Status != Routed || valid.Sequence != 1 || valid.Generation != next.ChannelGeneration {
			t.Fatalf("旧 %+v 新 %+v %+v", first, next, valid)
		}
		auditIDs(t, ctx, audit, queue, req.MessageID)
		t.Logf("F1 submit=2 accepted=2 sent_path=2 unknown=1 routed=1 pending_at_fault=1 unsettled=0 old=%+v new=%+v", first, next)
	})
	t.Run("connection-pending", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		const route = "wp2-connection"
		_, audit, queue := fixtureQueue(t, ctx, route)
		proxy := newPauseProxy(t, os.Getenv("TASKMESH_AMQP_ADDR"))
		t.Setenv("TASKMESH_AMQP_ADDR", proxy.listener.Addr().String())
		m, err := NewPublisherManager(ctx, recoveryTestConfig)
		if err != nil {
			t.Fatal(err)
		}
		defer shutdownManager(t, m)
		first := awaitState(t, ctx, m, func(s RecoveryStatus) bool { return s.Ready })
		proxy.pause.Store(true)
		pending, err := m.Submit(ctx, request(route, "f2-old"))
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-proxy.held:
		case <-ctx.Done():
			t.Fatal("未拦住所选连接的 Broker 响应")
		}
		// 独立连接查看同一队列，证明 Broker 已持有消息而发布收据仍未完成。
		q, err := audit.QueueInspect(queue)
		if err != nil || q.Messages != 1 || m.PeakInFlight() != 1 {
			t.Fatalf("Broker/在途取证: %+v %v", q, err)
		}
		select {
		case r := <-pending:
			t.Fatalf("断线前已结算 %+v", r)
		default:
		}
		proxy.breakLink()
		old := result(t, pending)
		if old.Status != Unknown || old.Sequence != 1 || old.Generation != first.ChannelGeneration {
			t.Fatal(old)
		}
		next := awaitState(t, ctx, m, func(s RecoveryStatus) bool { return s.Ready && s.ConnectionGeneration != first.ConnectionGeneration })
		valid := managedResult(t, ctx, m, request(route, "f2-new"))
		if valid.Status != Routed || valid.Sequence != 1 || valid.Generation == old.Generation || valid.ConnectionGeneration != next.ConnectionGeneration {
			t.Fatal(valid)
		}
		auditIDs(t, ctx, audit, queue, "f2-old", "f2-new")
		t.Logf("F2 submit=2 accepted=2 sent_path=2 unknown=1 routed=1 pending_at_fault=1 unsettled=0；UNKNOWN 实际入队 1；旧 %+v 新 %+v", first, next)
	})
	t.Run("broker-outage", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Second)
		defer cancel()
		const route = "wp2-outage"
		_, _, queue := fixtureQueue(t, ctx, route)
		m, err := NewPublisherManager(ctx, recoveryTestConfig)
		if err != nil {
			t.Fatal(err)
		}
		defer shutdownManager(t, m)
		old := awaitState(t, ctx, m, func(s RecoveryStatus) bool { return s.Ready })
		docker := func(args ...string) {
			t.Helper()
			if output, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput(); err != nil {
				t.Fatalf("docker %v: %v %s", args, err, output)
			}
		}
		docker("stop", "--time", "1", container)
		t.Cleanup(func() { _ = exec.Command("docker", "start", container).Run() })
		unavailable := awaitState(t, ctx, m, func(s RecoveryStatus) bool { return !s.Ready && s.DialAttempts >= old.DialAttempts+3 })
		if r, err := m.Submit(ctx, request(route, "f3-refused")); r != nil || !errors.Is(err, ErrRecovering) {
			t.Fatalf("恢复间接纳: %v", err)
		}
		cancelled, stop := context.WithCancel(ctx)
		stop()
		if r, err := m.Submit(cancelled, request(route, "f3-cancelled")); r != nil || !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		doomed, err := NewPublisherManager(ctx, recoveryTestConfig)
		if err != nil {
			t.Fatal(err)
		}
		awaitState(t, ctx, doomed, func(s RecoveryStatus) bool { return s.DialAttempts >= 2 })
		shutdownManager(t, doomed)
		attempts := doomed.Status().DialAttempts
		docker("start", container)
		ready := awaitState(t, ctx, m, func(s RecoveryStatus) bool { return s.Ready && s.ConnectionGeneration != old.ConnectionGeneration })
		if doomed.Status().Ready || doomed.Status().DialAttempts != attempts {
			t.Fatal("关闭的管理器重新拨号")
		}
		valid := managedResult(t, ctx, m, request(route, "f3-new"))
		if valid.Status != Routed || valid.Sequence != 1 {
			t.Fatal(valid)
		}
		_, audit, newQueue := fixtureQueue(t, ctx, route)
		if queue != newQueue {
			t.Fatal("持久队列变化")
		}
		auditIDs(t, ctx, audit, queue, "f3-new")
		t.Logf("F3 submit=3 accepted=1 sent_path=1 not_sent=2 routed=1 pending_at_fault=0 unsettled=0，停机拨号 %+v 恢复 %+v，关闭的管理器拨号计数 %d", unavailable, ready, attempts)
	})
	t.Run("close-pending", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		const route = "wp2-slow-close"
		_, audit, queue := fixtureQueue(t, ctx, route)
		proxy := newPauseProxy(t, os.Getenv("TASKMESH_AMQP_ADDR"))
		t.Setenv("TASKMESH_AMQP_ADDR", proxy.listener.Addr().String())
		m, err := NewPublisherManager(ctx, RecoveryConfig{Window: 1, ConfirmTimeout: time.Second, IOTimeout: 500 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		defer shutdownManager(t, m)
		before := awaitState(t, ctx, m, func(s RecoveryStatus) bool { return s.Ready })
		proxy.pause.Store(true)
		pending, err := m.Submit(ctx, request(route, "f4-drain"))
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-proxy.held:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		select {
		case r := <-pending:
			t.Fatalf("关闭前已结算 %+v", r)
		default:
		}
		started := time.Now()
		closeCtx, limit := context.WithTimeout(ctx, 3*time.Second)
		defer limit()
		if err = m.Close(closeCtx); err != nil {
			t.Fatal(err)
		}
		got := result(t, pending)
		if got.Status != Unknown || got.Sequence != 1 || m.Status().Ready || m.Status().DialAttempts != before.DialAttempts {
			t.Fatal(got, m.Status())
		}
		proxy.breakLink()
		auditIDs(t, ctx, audit, queue, "f4-drain")
		t.Logf("F4 submit=1 accepted=1 sent_path=1 unknown=1 pending_at_close=1 unsettled=0；Broker 实际入队 1；关闭耗时 %s", time.Since(started))
	})

}

type pauseProxy struct {
	listener     net.Listener
	pause        atomic.Bool
	held, broken chan struct{}
	breakOnce    sync.Once
}

func newPauseProxy(t *testing.T, brokerAddress string) *pauseProxy {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &pauseProxy{listener: listener, held: make(chan struct{}), broken: make(chan struct{})}
	t.Cleanup(func() { p.breakLink(); _ = listener.Close() })
	go func() {
		first := true
		for {
			downstream, err := listener.Accept()
			if err != nil {
				return
			}
			upstream, err := net.DialTimeout("tcp", brokerAddress, time.Second)
			if err != nil {
				_ = downstream.Close()
				continue
			}
			go func(heldConnection bool) {
				defer upstream.Close()
				defer downstream.Close()
				go func() { _, _ = io.Copy(upstream, downstream); _ = upstream.Close() }()
				buf := make([]byte, 32<<10)
				for {
					n, err := upstream.Read(buf)
					if n > 0 {
						if heldConnection && p.pause.Load() {
							close(p.held)
							<-p.broken
							return
						}
						if _, err := downstream.Write(buf[:n]); err != nil {
							return
						}
					}
					if err != nil {
						return
					}
				}
			}(first)
			first = false
		}
	}()
	return p
}

func (p *pauseProxy) breakLink() { p.breakOnce.Do(func() { close(p.broken) }) }

func TestRecoveryCloseDuringHandshake(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	t.Setenv("TASKMESH_AMQP_ADDR", listener.Addr().String())
	t.Setenv("TASKMESH_AMQP_USER", "fixture")
	t.Setenv("TASKMESH_AMQP_PASSWORD", "fixture")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	m, err := NewPublisherManager(ctx, recoveryTestConfig)
	if err != nil {
		t.Fatal(err)
	}
	peer, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	closeCtx, limit := context.WithTimeout(ctx, 500*time.Millisecond)
	defer limit()
	if err = m.Close(closeCtx); err != nil {
		t.Fatal(err)
	}
	if m.Status().Ready || m.Status().DialAttempts != 1 {
		t.Fatal(m.Status())
	}
	if _, err = m.Submit(ctx, request("r", "late")); !errors.Is(err, ErrPublisherClosed) {
		t.Fatal(err)
	}
}

func TestCoReadyClosePreventsSuccess(t *testing.T) {
	for _, ack := range []bool{true, false} {
		for _, returned := range []bool{true, false} {
			t.Run(fmt.Sprintf("ack=%t/return=%t", ack, returned), func(t *testing.T) {
				confirms := make(chan amqp.Confirmation, 1)
				returns := make(chan amqp.Return, 1)
				closeNotice := make(chan *amqp.Error, 1)
				p := startAsync(context.Background(), 1, time.Second, confirms, returns, closeNotice, func(_ context.Context, r PublishRequest) error {
					if returned {
						returns <- amqp.Return{MessageId: r.MessageID, ReplyCode: 312}
					}
					confirms <- amqp.Confirmation{DeliveryTag: 1, Ack: ack}
					close(closeNotice)
					return nil
				}, func() {}, 0)
				got := result(t, receipt(t, p, context.Background(), "race"))
				if got.Status != Unknown {
					t.Fatal(got)
				}
			})
		}
	}
}

func TestLateOldNotificationDoesNotSettleNewSequence(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	oldCtx, stopOld := context.WithCancel(ctx)
	defer stopOld()
	makeSession := func(lifetime context.Context, id uint64) (*AsyncPublisher, chan amqp.Confirmation, chan struct{}) {
		confirm := make(chan amqp.Confirmation, 1)
		sent := make(chan struct{}, 1)
		p := startAsync(lifetime, 1, time.Second, confirm, make(chan amqp.Return, 1), nil,
			func(context.Context, PublishRequest) error { sent <- struct{}{}; return nil }, func() {}, id)
		return p, confirm, sent
	}
	old, late, oldSent := makeSession(oldCtx, 1)
	abandoned := receipt(t, old, ctx, "same-stable-id")
	<-oldSent
	stopOld()
	first := result(t, abandoned)
	if first.Status != Unknown || first.Sequence != 1 {
		t.Fatal(first)
	}
	if err := old.Close(ctx); err != nil {
		t.Fatal(err)
	}
	current, confirm, sent := makeSession(ctx, 2)
	pending := receipt(t, current, ctx, "same-stable-id")
	<-sent
	late <- amqp.Confirmation{DeliveryTag: 1, Ack: true}
	select {
	case r := <-pending:
		t.Fatalf("旧确认结算新代际: %+v", r)
	default:
	}
	confirm <- amqp.Confirmation{DeliveryTag: 1, Ack: true}
	last := result(t, pending)
	if last.Status != Routed || last.Generation == first.Generation || last.ConnectionGeneration != 2 || last.Sequence != 1 {
		t.Fatal(last)
	}
	if err := current.Close(ctx); err != nil {
		t.Fatal(err)
	}
}
