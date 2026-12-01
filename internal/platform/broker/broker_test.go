package broker

import (
	"context"
	"errors"
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"
)

func TestWaitConfirmFailures(t *testing.T) {
	t.Run("nack", func(t *testing.T) {
		confirms := make(chan amqp.Confirmation, 1)
		confirms <- amqp.Confirmation{DeliveryTag: 1, Ack: false}
		got, err := waitConfirm(context.Background(), confirms, nil, 1, "probe")
		if !got.Confirmed || got.Ack || !errors.Is(err, ErrNack) {
			t.Fatalf("outcome=%+v error=%v", got, err)
		}
	})
	t.Run("channel closed", func(t *testing.T) {
		confirms := make(chan amqp.Confirmation)
		close(confirms)
		got, err := waitConfirm(context.Background(), confirms, nil, 1, "probe")
		if got.Confirmed || !errors.Is(err, ErrUnknown) {
			t.Fatalf("outcome=%+v error=%v", got, err)
		}
	})
	t.Run("deadline", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 0)
		defer cancel()
		confirms := make(chan amqp.Confirmation, 1)
		confirms <- amqp.Confirmation{DeliveryTag: 1, Ack: true}
		got, err := waitConfirm(ctx, confirms, nil, 1, "probe")
		if got.Confirmed || !errors.Is(err, ErrUnknown) || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("outcome=%+v error=%v", got, err)
		}
	})
}
