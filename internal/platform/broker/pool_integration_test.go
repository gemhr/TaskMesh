package broker

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"testing"
	"time"
)

func TestPoolBrokerFaults(t *testing.T) {
	if os.Getenv("TASKMESH_RABBIT_INTEGRATION") != "1" || !strings.HasPrefix(os.Getenv("TASKMESH_WP2_BROKER"), "tm-stage3-wp3-") {
		t.Skip("需要 WP3 隔离 RabbitMQ")
	}
	for _, scenario := range []struct {
		name         string
		connections  int
		channelFault bool
	}{
		{"Channel404", 1, true},
		{"SharedConnection", 1, false},
		{"SeparateConnections", 2, false},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			route := "wp3-" + strings.ToLower(scenario.name)
			_, audit, queue := fixtureQueue(t, ctx, route)
			proxy := newPauseProxy(t, os.Getenv("TASKMESH_AMQP_ADDR"))
			t.Setenv("TASKMESH_AMQP_ADDR", proxy.listener.Addr().String())
			p, err := NewPublishPool(ctx, PoolConfig{Connections: scenario.connections, Channels: 2, Window: 1, GlobalWindow: 2, ConfirmTimeout: 5 * time.Second, IOTimeout: time.Second})
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close(ctx)
			wait := func(predicate func(PoolStatus) bool) PoolStatus {
				t.Helper()
				for {
					s := p.Status()
					if predicate(s) {
						return s
					}
					select {
					case <-ctx.Done():
						t.Fatalf("状态等待超时 %+v", s)
					case <-time.After(5 * time.Millisecond):
					}
				}
			}
			ready := func(s PoolStatus) bool { return s.Slots[0].Ready && s.Slots[1].Ready }
			submit := func(r PublishRequest) <-chan PublishResult {
				t.Helper()
				receipt, err := p.Submit(ctx, r)
				if err != nil {
					t.Fatal(err)
				}
				return receipt
			}
			before := wait(ready)
			if scenario.channelFault {
				bad := request(route, "bad-exchange")
				bad.Exchange = "wp3-no-such-exchange"
				failed := result(t, submit(bad))
				if failed.Status != Unknown {
					t.Fatalf("404 %+v", failed)
				}
				after := wait(func(s PoolStatus) bool {
					return ready(s) && s.Slots[failed.Slot].ChannelGeneration != before.Slots[failed.Slot].ChannelGeneration
				})
				if after.Slots[1-failed.Slot].ChannelGeneration != before.Slots[1-failed.Slot].ChannelGeneration || after.DialAttempts[0] != 1 {
					t.Fatalf("同连接其他 Channel 被重建 %+v", after)
				}
				var ids []string
				firstBySlot := map[int]PublishResult{}
				for i := range 16 {
					id := fmt.Sprintf("wp3-mixed-%d", i)
					out := submit(request(route, id))
					missing := submit(request("missing-wp3-route", id+"-return"))
					for j, receipt := range []<-chan PublishResult{out, missing} {
						got := result(t, receipt)
						if _, seen := firstBySlot[got.Slot]; !seen {
							firstBySlot[got.Slot] = got
						}
						if j == 0 && got.Status != Routed || j == 1 && (got.Status != Unroutable || !got.Ack || got.ReturnCode != 312) {
							t.Fatalf("混合路由 %+v", got)
						}
					}
					ids = append(ids, id)
					if len(firstBySlot) == 2 {
						break
					}
				}
				if len(firstBySlot) != 2 || firstBySlot[failed.Slot].Sequence != 1 ||
					firstBySlot[failed.Slot].Generation != after.Slots[failed.Slot].ChannelGeneration {
					t.Fatalf("混合路由或新代际首序号 %+v", firstBySlot)
				}
				auditIDs(t, ctx, audit, queue, ids...)
				t.Logf("404 前 %+v；恢复后 %+v；各 Slot 首条混合路由收据 %+v", before, after, firstBySlot)
				return
			}
			proxy.pause.Store(true)
			a := submit(request(route, "first"))
			// 共享连接的两条请求一定分别占据两个窗口。独立连接下健康链路
			// 可以先完成，因此记录过程中额外发送的命令并一并对账。
			ids := []string{"first", "second"}
			b := submit(request(route, "second"))
			if scenario.connections == 2 {
				for i := 2; ; i++ {
					select {
					case <-proxy.held:
					case ra := <-a:
						if ra.Status != Routed {
							t.Fatal(ra)
						}
						id := fmt.Sprintf("extra-%d", i)
						ids = append(ids, id)
						a = submit(request(route, id))
						continue
					case rb := <-b:
						if rb.Status != Routed {
							t.Fatal(rb)
						}
						id := fmt.Sprintf("extra-%d", i)
						ids = append(ids, id)
						b = submit(request(route, id))
						continue
					case <-ctx.Done():
						t.Fatal(ctx.Err())
					}
					break
				}
			}
			select {
			case <-proxy.held:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			wait(func(s PoolStatus) bool {
				q, err := audit.QueueInspect(queue)
				if err != nil {
					t.Fatal(err)
				}
				if scenario.connections == 1 {
					return s.InFlight == 2 && q.Messages == 2
				}
				return q.Messages == len(ids) && s.InFlight == 1
			})
			if scenario.connections == 1 {
				short, stop := context.WithTimeout(ctx, 50*time.Millisecond)
				_, err := p.Submit(short, request(route, "cancelled"))
				stop()
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("满窗取消 %v", err)
				}
			}
			proxy.breakLink()
			first, second := result(t, a), result(t, b)
			if first.Slot == second.Slot {
				t.Fatalf("两条命令进入同一 Slot %+v %+v", first, second)
			}
			failed := first
			if second.Status == Unknown {
				failed = second
			}
			if failed.Status != Unknown {
				t.Fatalf("断线后没有 UNKNOWN %+v %+v", first, second)
			}
			other := first
			if other.Slot == failed.Slot {
				other = second
			}
			if (scenario.connections == 1 && other.Status != Unknown) || (scenario.connections == 2 && other.Status != Routed) {
				t.Fatalf("故障范围错误 %+v %+v", first, second)
			}
			after := wait(func(s PoolStatus) bool {
				return ready(s) && s.Slots[failed.Slot].ConnectionGeneration != before.Slots[failed.Slot].ConnectionGeneration
			})
			if (after.Slots[other.Slot].ConnectionGeneration == before.Slots[other.Slot].ConnectionGeneration) != (scenario.connections == 2) ||
				after.DialAttempts[before.Slots[failed.Slot].Connection] != 2 || after.Peak > 2 {
				t.Fatalf("恢复范围或预算错误 %+v", after)
			}
			if got := result(t, submit(request(route, "recovered"))); got.Status != Routed {
				t.Fatal(got)
			}
			deliveries, err := audit.Consume(queue, "wp3-audit", false, false, false, false, nil)
			if err != nil {
				t.Fatal(err)
			}
			ids = append(ids, "recovered")
			seen := make(map[string]bool, len(ids))
			for _, id := range ids {
				seen[id] = false
			}
			for range ids {
				select {
				case d := <-deliveries:
					if duplicate, exists := seen[d.MessageId]; duplicate || !exists {
						t.Fatalf("意外消息 %q", d.MessageId)
					}
					seen[d.MessageId] = true
					if err := d.Ack(false); err != nil {
						t.Fatal(err)
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			if err := audit.Cancel("wp3-audit", false); err != nil {
				t.Fatal(err)
			}
			q, err := audit.QueueInspect(queue)
			if err != nil || q.Messages != 0 {
				t.Fatalf("队列残留 %+v %v", q, err)
			}
			if err := p.Close(ctx); err != nil {
				t.Fatal(err)
			}
			final := p.Status()
			if final.InFlight != 0 || final.Slots[0].Ready || final.Slots[1].Ready {
				t.Fatalf("关闭未收敛 %+v", final)
			}
			t.Logf("断线前 %+v；收据 %+v %+v；恢复后 %+v；关闭后 %+v；%d 条唯一对账", before, first, second, after, final, len(ids))
		})
	}
}

func TestPoolCloseDuringRecovery(t *testing.T) {
	listener, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	t.Setenv("TASKMESH_AMQP_ADDR", listener.Addr().String())
	t.Setenv("TASKMESH_AMQP_USER", "fixture")
	t.Setenv("TASKMESH_AMQP_PASSWORD", "fixture")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = listener.SetDeadline(time.Now().Add(time.Second))
	p, err := NewPublishPool(ctx, PoolConfig{Connections: 1, Channels: 2, Window: 2, GlobalWindow: 3, ConfirmTimeout: time.Second, IOTimeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	peer, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	before := p.Status()
	if before.Slots[0].Window != 2 || before.Slots[1].Window != 1 {
		t.Fatal(before)
	}
	if _, err := p.Submit(ctx, request("fixture", "before")); !errors.Is(err, ErrRecovering) {
		t.Fatal(err)
	}
	errs := make(chan error, 16)
	initial := make(chan struct{})
	for i := range 16 {
		go func() {
			<-initial
			_, err := p.Submit(ctx, request("fixture", fmt.Sprint(i)))
			errs <- err
		}()
	}
	close(initial)
	closeCtx, cancelClose := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancelClose()
	if err := p.Close(closeCtx); err != nil {
		t.Fatal(err)
	}
	for range 16 {
		if err := <-errs; !errors.Is(err, ErrRecovering) && !errors.Is(err, ErrPublisherClosed) {
			t.Fatal(err)
		}
	}
	after := p.Status()
	if after.InFlight != 0 || after.DialAttempts[0] != 1 || after.Slots[0].Ready || after.Slots[1].Ready {
		t.Fatal(after)
	}
	if _, err := p.Submit(ctx, request("fixture", "after")); !errors.Is(err, ErrPublisherClosed) {
		t.Fatal(err)
	}
}
