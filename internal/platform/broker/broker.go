package broker

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"regexp"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const Exchange = "taskmesh.execution.v1"

// 固定客户端的同步通知丢弃时限为 5s，确认窗口不得超过该值。
const confirmTimeout = 5 * time.Second

var executorID = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)

type boundedConn struct {
	net.Conn
	timeout time.Duration
}

func (c boundedConn) Write(p []byte) (int, error) {
	if err := c.SetWriteDeadline(time.Now().Add(c.timeout)); err != nil {
		return 0, err
	}
	return c.Conn.Write(p)
}

func Dial(ctx context.Context, timeout time.Duration) (*amqp.Connection, error) {
	conn, _, err := dialSocket(ctx, timeout)
	return conn, err
}

// dialSocket 仅向拥有整条连接的恢复管理器交出原始套接字。
func dialSocket(ctx context.Context, timeout time.Duration) (*amqp.Connection, net.Conn, error) {
	addr, user, password := os.Getenv("TASKMESH_AMQP_ADDR"), os.Getenv("TASKMESH_AMQP_USER"), os.Getenv("TASKMESH_AMQP_PASSWORD")
	if addr == "" || user == "" || password == "" {
		return nil, nil, errors.New("TASKMESH_AMQP_ADDR, TASKMESH_AMQP_USER and TASKMESH_AMQP_PASSWORD are required")
	}
	uri := url.URL{Scheme: "amqp", Host: addr, User: url.UserPassword(user, password), Path: "/"}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	dialer := net.Dialer{}
	var socket net.Conn
	var cancelHandshake func() bool
	conn, err := amqp.DialConfig(uri.String(), amqp.Config{
		Heartbeat: 5 * time.Second,
		Dial: func(network, addr string) (net.Conn, error) {
			raw, err := dialer.DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			deadline, _ := ctx.Deadline()
			if err := raw.SetDeadline(deadline); err != nil {
				raw.Close()
				return nil, err
			}
			socket = raw
			cancelHandshake = context.AfterFunc(ctx, func() { _ = raw.Close() })
			return boundedConn{Conn: raw, timeout: timeout}, nil
		},
	})
	if cancelHandshake != nil {
		cancelHandshake()
	}
	if err == nil && ctx.Err() != nil {
		_ = socket.Close()
		err = ctx.Err()
	}
	if err != nil {
		if socket != nil {
			_ = socket.Close()
		}
		// URI 解析错误可能附带凭据，日志只公开失败类别。
		var protocol *amqp.Error
		if errors.As(err, &protocol) {
			return nil, nil, fmt.Errorf("connect RabbitMQ: AMQP reply %d", protocol.Code)
		}
		var network *net.OpError
		if errors.As(err, &network) {
			return nil, nil, fmt.Errorf("connect RabbitMQ: %w", network)
		}
		return nil, nil, fmt.Errorf("connect RabbitMQ: %T", err)
	}
	return conn, socket, nil
}

func Declare(ch *amqp.Channel, id string) (string, error) {
	if !executorID.MatchString(id) {
		return "", errors.New("invalid executor routing ID")
	}
	if err := ch.ExchangeDeclare(Exchange, "direct", true, false, false, false, nil); err != nil {
		return "", err
	}
	name := "taskmesh.executor." + id + ".commands.v1"
	if _, err := ch.QueueDeclare(name, true, false, false, false, amqp.Table{
		"x-queue-type": "quorum", "x-quorum-initial-group-size": int32(1), "x-single-active-consumer": true,
		"x-max-length": int32(10000), "x-max-length-bytes": int32(128 << 20), "x-overflow": "reject-publish",
	}); err != nil {
		return "", err
	}
	return name, ch.QueueBind(name, id, Exchange, false, nil)
}

type Outcome struct {
	Confirmed bool
	Ack       bool
	Return    *amqp.Return
}

var ErrUnknown = errors.New("publish outcome unknown")
var ErrNack = errors.New("publish negatively acknowledged")
var ErrUnroutable = errors.New("publish unroutable")

// Publisher 独占 Channel。调用者串行使用，结果未知时废弃 Channel。
type Publisher struct {
	channel  *amqp.Channel
	confirms <-chan amqp.Confirmation
	returns  <-chan amqp.Return
	unusable bool
}

func NewPublisher(ch *amqp.Channel) (*Publisher, error) {
	if err := ch.Confirm(false); err != nil {
		return nil, err
	}
	return &Publisher{channel: ch, confirms: ch.NotifyPublish(make(chan amqp.Confirmation, 1)), returns: ch.NotifyReturn(make(chan amqp.Return, 1))}, nil
}

func (p *Publisher) Publish(ctx context.Context, key, id string, body []byte) (Outcome, error) {
	if p.unusable {
		return Outcome{}, fmt.Errorf("%w: channel must be replaced", ErrUnknown)
	}
	if id == "" {
		return Outcome{}, errors.New("message ID is required")
	}
	if err := ctx.Err(); err != nil {
		return Outcome{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, confirmTimeout)
	defer cancel()
	seq := p.channel.GetNextPublishSeqNo()
	err := p.channel.PublishWithContext(ctx, Exchange, key, true, false, amqp.Publishing{
		MessageId: id, Body: body, ContentType: "application/json", DeliveryMode: amqp.Persistent,
	})
	if err != nil {
		p.unusable = true
		return Outcome{}, fmt.Errorf("%w: %w", ErrUnknown, err)
	}
	outcome, err := waitConfirm(ctx, p.confirms, p.returns, seq, id)
	if errors.Is(err, ErrUnknown) {
		p.unusable = true
	}
	return outcome, err
}

func waitConfirm(ctx context.Context, confirms <-chan amqp.Confirmation, returns <-chan amqp.Return, seq uint64, id string) (Outcome, error) {
	select {
	case <-ctx.Done():
		return Outcome{}, fmt.Errorf("%w: %w", ErrUnknown, ctx.Err())
	case confirm, ok := <-confirms:
		if err := ctx.Err(); err != nil {
			return Outcome{}, fmt.Errorf("%w: %w", ErrUnknown, err)
		}
		if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
			return Outcome{}, fmt.Errorf("%w: %w", ErrUnknown, context.DeadlineExceeded)
		}
		if !ok || confirm.DeliveryTag != seq {
			return Outcome{}, fmt.Errorf("%w: confirmation missing or sequence mismatch", ErrUnknown)
		}
		outcome := Outcome{Confirmed: true, Ack: confirm.Ack}
		// v1.17.0 在同一帧读取循环同步分发 Return 后才分发 Confirm。
		// 专用 Channel 最多一个在途，容量 1 的 Return 缓冲必有空位。
		select {
		case ret, ok := <-returns:
			if ok {
				if ret.MessageId != id {
					return outcome, fmt.Errorf("%w: return message ID mismatch", ErrUnknown)
				}
				outcome.Return = &ret
				return outcome, ErrUnroutable
			}
		default:
		}
		if !confirm.Ack {
			return outcome, ErrNack
		}
		return outcome, nil
	}
}
