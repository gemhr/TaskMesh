package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/gemhr/TaskMesh/internal/platform/broker"
	amqp "github.com/rabbitmq/amqp091-go"
)

const messageBody = `{"scope":"wp2-smoke"}`

func rabbitSmoke(ctx context.Context, id string, before bool) error {
	conn, err := broker.Dial(ctx, 5*time.Second)
	if err != nil {
		return err
	}
	defer func() { _ = conn.CloseDeadline(time.Now().Add(3 * time.Second)) }()
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	key := "smoke-" + id
	queue := "taskmesh.executor." + key + ".commands.v1"
	if !before {
		if err := queueCount(ch, queue, 1); err != nil {
			return err
		}
		fmt.Printf("RabbitMQ after_restart ready=1 queue=%s\n", queue)
		delivery, err := consume(ctx, ch, queue, id+"-persistent")
		if err != nil {
			return err
		}
		if err := delivery.Ack(false); err != nil {
			return err
		}
		if err := queueCount(ch, queue, 0); err != nil {
			return err
		}
		fmt.Printf("RabbitMQ restored id=%s body=%s delivery_mode=%d acked=true ready=0\n", delivery.MessageId, delivery.Body, delivery.DeliveryMode)
		return nil
	}
	if _, err := broker.Declare(ch, key); err != nil {
		return err
	}
	p, err := broker.NewPublisher(ch)
	if err != nil {
		return err
	}
	publish := func(key, suffix string) (broker.Outcome, error) {
		callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		return p.Publish(callCtx, key, id+suffix, []byte(messageBody))
	}
	// Broker 的 ACK 与 mandatory Return 可以同时出现，持续使用同一专用 Channel 验证边界。
	for i := 0; i < 3; i++ {
		suffix := fmt.Sprintf("-missing-%d", i)
		out, err := publish(key+"-absent", suffix)
		if !errors.Is(err, broker.ErrUnroutable) || !out.Confirmed || !out.Ack || out.Return == nil ||
			out.Return.MessageId != id+suffix || out.Return.ReplyCode != 312 || string(out.Return.Body) != messageBody {
			return fmt.Errorf("expected NO_ROUTE and publisher ACK for %s: %+v %v", id+suffix, out, err)
		}
		fmt.Printf("RabbitMQ id=%s broker_ack=%t returned=%d routed=false\n", out.Return.MessageId, out.Ack, out.Return.ReplyCode)
	}
	out, err := publish(key, "-redeliver")
	if err != nil || !out.Confirmed || !out.Ack || out.Return != nil {
		return fmt.Errorf("expected confirmed routing: %+v %v", out, err)
	}
	fmt.Printf("RabbitMQ id=%s broker_ack=true routed=true\n", id+"-redeliver")
	if err := redelivery(ctx, conn, queue, id+"-redeliver"); err != nil {
		return err
	}
	if err := queueCount(ch, queue, 0); err != nil {
		return err
	}
	out, err = publish(key, "-persistent")
	if err != nil || !out.Confirmed || !out.Ack || out.Return != nil {
		return fmt.Errorf("expected confirmed durable publish: %+v %v", out, err)
	}
	if err := queueCount(ch, queue, 1); err != nil {
		return err
	}
	fmt.Printf("RabbitMQ before_restart ready=1 queue=%s persistent_id=%s\n", queue, id+"-persistent")
	return nil
}

func redelivery(ctx context.Context, conn *amqp.Connection, queue, id string) error {
	first, err := conn.Channel()
	if err != nil {
		return err
	}
	delivery, err := consume(ctx, first, queue, id)
	if err != nil {
		return err
	}
	if delivery.Redelivered {
		return errors.New("first delivery unexpectedly marked redelivered")
	}
	if err := first.Close(); err != nil {
		return err
	}

	second, err := conn.Channel()
	if err != nil {
		return err
	}
	defer second.Close()
	delivery, err = consume(ctx, second, queue, id)
	if err != nil {
		return err
	}
	if !delivery.Redelivered {
		return errors.New("missing redelivery flag")
	}
	if err := delivery.Ack(false); err != nil {
		return err
	}
	// 同一 Channel 的同步检查发生于 ACK 帧处理之后。
	if err := queueCount(second, queue, 0); err != nil {
		return err
	}
	fmt.Printf("RabbitMQ id=%s first_ack=false redelivered=true manual_ack=true ready=0\n", id)
	return nil
}

func consume(ctx context.Context, ch *amqp.Channel, queue, id string) (amqp.Delivery, error) {
	if err := ch.Qos(1, 0, false); err != nil {
		return amqp.Delivery{}, err
	}
	msgs, err := ch.ConsumeWithContext(ctx, queue, "", false, false, false, false, nil)
	if err != nil {
		return amqp.Delivery{}, err
	}
	select {
	case <-ctx.Done():
		return amqp.Delivery{}, ctx.Err()
	case d, ok := <-msgs:
		if !ok || d.MessageId != id || string(d.Body) != messageBody || d.DeliveryMode != amqp.Persistent {
			return amqp.Delivery{}, fmt.Errorf("unexpected delivery for %s", id)
		}
		return d, nil
	}
}

func queueCount(ch *amqp.Channel, queue string, want int) error {
	state, err := ch.QueueInspect(queue)
	if err != nil {
		return err
	}
	if state.Messages != want {
		return fmt.Errorf("queue %s ready=%d, expected %d", queue, state.Messages, want)
	}
	return nil
}
