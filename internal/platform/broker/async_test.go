package broker

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

func request(key, id string) PublishRequest {
	return PublishRequest{MessageID: id, Exchange: Exchange, RoutingKey: key, Body: []byte("{}")}
}

func receipt(t *testing.T, p *AsyncPublisher, ctx context.Context, id string) <-chan PublishResult {
	t.Helper()
	r, err := p.Submit(ctx, request("route", id))
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func result(t *testing.T, r <-chan PublishResult) PublishResult {
	t.Helper()
	select {
	case result, ok := <-r:
		if !ok {
			t.Fatal("缺少收据")
		}
		if _, open := <-r; open {
			t.Fatal("重复结算")
		}
		return result
	case <-time.After(3 * time.Second):
		t.Fatal("等待收据超时")
		return PublishResult{}
	}
}

func TestAsyncWindowReturnNackAndDrain(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	confirmations := make(chan amqp.Confirmation, 2)
	returns := make(chan amqp.Return, 2)
	sent := make(chan string, 2)
	p := startAsync(ctx, 2, time.Second, confirmations, returns, nil, func(_ context.Context, r PublishRequest) error {
		sent <- r.MessageID
		return nil
	}, func() {}, 0)
	a := receipt(t, p, ctx, "a")
	duplicate := receipt(t, p, ctx, "a")
	if got := result(t, duplicate); got.Status != NotSent || !errors.Is(got.Err, ErrDuplicateInFlight) {
		t.Fatal(got)
	}
	b := receipt(t, p, ctx, "b")
	if <-sent != "a" || <-sent != "b" {
		t.Fatal("发布顺序不符")
	}
	short, expire := context.WithTimeout(ctx, 20*time.Millisecond)
	defer expire()
	if _, err := p.Submit(short, request("route", "blocked")); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	returns <- amqp.Return{MessageId: "b", ReplyCode: 312}
	confirmations <- amqp.Confirmation{DeliveryTag: 1, Ack: false}
	confirmations <- amqp.Confirmation{DeliveryTag: 2, Ack: true}
	if got := result(t, a); got.Status != Nacked || got.Sequence != 1 || !got.Confirmed {
		t.Fatal(got)
	}
	if got := result(t, b); got.Status != Unroutable || got.Sequence != 2 || !got.Ack || got.ReturnCode != 312 {
		t.Fatal(got)
	}
	tail := receipt(t, p, ctx, "a")
	<-sent
	closeDone := make(chan error, 1)
	go func() { closeDone <- p.Close(ctx) }()
	confirmations <- amqp.Confirmation{DeliveryTag: 3, Ack: true}
	if got := result(t, tail); got.Status != Routed || got.Sequence != 3 {
		t.Fatal(got)
	}
	if err := <-closeDone; err != nil {
		t.Fatal(err)
	}
	if p.PeakInFlight() != 2 {
		t.Fatal(p.PeakInFlight())
	}
	if _, err := p.Submit(ctx, request("route", "late")); !errors.Is(err, ErrPublisherClosed) {
		t.Fatal(err)
	}
}

func TestAsyncFaultsSettleUnknown(t *testing.T) {
	for _, fault := range []string{"timeout", "cancel", "close", "send", "mismatch"} {
		t.Run(fault, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			confirmations := make(chan amqp.Confirmation, 1)
			returns := make(chan amqp.Return, 1)
			closed := make(chan *amqp.Error, 1)
			sent := make(chan struct{}, 2)
			window := 1
			if fault == "close" {
				window = 2
			}
			p := startAsync(ctx, window, 100*time.Millisecond, confirmations, returns, closed, func(context.Context, PublishRequest) error {
				sent <- struct{}{}
				if fault == "send" {
					return errors.New("写结果未知")
				}
				return nil
			}, func() {}, 0)
			r := receipt(t, p, ctx, "inflight")
			<-sent
			var second <-chan PublishResult
			if fault == "close" {
				second = receipt(t, p, ctx, "second")
				<-sent
			}
			switch fault {
			case "cancel":
				cancel()
			case "close":
				close(closed)
			case "mismatch":
				returns <- amqp.Return{MessageId: "unknown", ReplyCode: 312}
			}
			got := result(t, r)
			if got.Status != Unknown || !errors.Is(got.Err, ErrUnknown) || got.Sequence != 1 {
				t.Fatal(got)
			}
			if second != nil {
				if got := result(t, second); got.Status != Unknown || got.Sequence != 2 {
					t.Fatal(got)
				}
			}
		})
	}
}

func TestAsyncRabbitMixed(t *testing.T) {
	if os.Getenv("TASKMESH_RABBIT_INTEGRATION") != "1" {
		t.Skip("需要隔离的真实 RabbitMQ")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := Dial(ctx, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.CloseDeadline(time.Now().Add(time.Second)) }()
	topology, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	const route = "wp1-integration"
	if _, err = Declare(topology, route); err != nil {
		t.Fatal(err)
	}
	p, err := NewAsyncPublisher(ctx, conn, 16, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	// 每个调用方独立提交，混合消息共用一个 Channel。
	const total = 33
	received := make(chan error, total)
	for i := 0; i < total; i++ {
		go func() {
			key := route
			expected := Routed
			if i%3 == 0 {
				key += "-absent"
				expected = Unroutable
			}
			r, err := p.Submit(ctx, request(key, time.Now().Format("150405.000000000")+"-"+string(rune('a'+i))))
			if err == nil {
				got := <-r
				if got.Status != expected || !got.Ack || (expected == Unroutable && got.ReturnCode != 312) {
					err = errors.New("混合路由结算错误: " + string(got.Status))
				}
			}
			received <- err
		}()
	}
	for range total {
		if err := <-received; err != nil {
			t.Fatal(err)
		}
	}
	if err = p.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if peak := p.PeakInFlight(); peak < 2 || peak > 16 {
		t.Fatalf("峰值在途 %d", peak)
	}
	t.Logf("真实混合路由 %d 条，峰值在途 %d", total, p.PeakInFlight())
}
