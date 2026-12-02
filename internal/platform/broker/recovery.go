package broker

import (
	"context"
	"errors"
	"math/rand/v2"
	"net"
	"sync/atomic"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

var ErrRecovering = errors.New("发布会话恢复中，消息未接纳")
var connectionGeneration atomic.Uint64

type RecoveryConfig struct {
	Window                    int
	ConfirmTimeout, IOTimeout time.Duration
}

type RecoveryStatus struct {
	Ready                                                 bool
	ConnectionGeneration, ChannelGeneration, DialAttempts uint64
}

// PublisherManager 独占一个连接及一个发布会话。仅恢复未来接纳能力。
type PublisherManager struct {
	ctx      context.Context
	cancel   context.CancelFunc
	done     chan struct{}
	current  atomic.Pointer[AsyncPublisher]
	attempts atomic.Uint64
}

func NewPublisherManager(parent context.Context, cfg RecoveryConfig) (*PublisherManager, error) {
	if cfg.Window < 1 || cfg.Window > 512 || cfg.IOTimeout <= 0 || cfg.ConfirmTimeout <= 0 || cfg.ConfirmTimeout > confirmTimeout {
		return nil, errors.New("无效的发布恢复参数")
	}
	if err := parent.Err(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(parent)
	m := &PublisherManager{ctx: ctx, cancel: cancel, done: make(chan struct{})}
	go m.run(parent, cfg)
	return m, nil
}

// Submit 在恢复期间立即拒绝。代际竞态下不改投另一会话。
func (m *PublisherManager) Submit(ctx context.Context, r PublishRequest) (<-chan PublishResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if m.ctx.Err() != nil {
		return nil, ErrPublisherClosed
	}
	p := m.current.Load()
	if p == nil {
		return nil, ErrRecovering
	}
	receipt, err := p.Submit(ctx, r)
	if errors.Is(err, ErrPublisherClosed) && m.ctx.Err() == nil {
		return nil, ErrRecovering
	}
	return receipt, err
}

func (m *PublisherManager) Status() RecoveryStatus {
	state := RecoveryStatus{DialAttempts: m.attempts.Load()}
	p := m.current.Load()
	if p == nil || m.ctx.Err() != nil {
		return state
	}
	select {
	case <-p.stop:
		return state
	default:
	}
	state.Ready = true
	state.ConnectionGeneration, state.ChannelGeneration = p.connectionGeneration, p.generation
	return state
}

func (m *PublisherManager) PeakInFlight() int {
	if p := m.current.Load(); p != nil {
		return p.PeakInFlight()
	}
	return 0
}

// Close 停止拨号和接纳。有效会话可在有界时间内排空。
func (m *PublisherManager) Close(ctx context.Context) error {
	m.cancel()
	if p := m.current.Load(); p != nil {
		p.stopOnce.Do(func() { close(p.stop) })
	}
	select {
	case <-m.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (m *PublisherManager) run(parent context.Context, cfg RecoveryConfig) {
	defer close(m.done)
	defer m.cancel()
	var conn *amqp.Connection
	var socket net.Conn
	var connClosed <-chan *amqp.Error
	var gen uint64
	defer func() {
		if socket != nil {
			_ = socket.Close()
		}
	}()
	const minBackoff = 100 * time.Millisecond
	const maxBackoff = 2 * time.Second
	backoff := minBackoff
	for m.ctx.Err() == nil {
		if conn == nil || conn.IsClosed() {
			if socket != nil {
				_ = socket.Close()
			}
			m.attempts.Add(1)
			var err error
			conn, socket, err = dialSocket(m.ctx, cfg.IOTimeout)
			if err != nil {
				waitRecovery(m.ctx, backoff)
				backoff = min(backoff*2, maxBackoff)
				continue
			}
			gen = connectionGeneration.Add(1)
			connClosed = conn.NotifyClose(make(chan *amqp.Error, 1))
		}
		p, err := m.openSession(parent, conn, socket, cfg, gen)
		if err != nil {
			_ = socket.Close()
			conn, socket = nil, nil
			waitRecovery(m.ctx, backoff)
			backoff = min(backoff*2, maxBackoff)
			continue
		}
		if m.ctx.Err() == nil {
			m.current.Store(p)
			select {
			case <-m.ctx.Done():
			case <-connClosed:
			case <-p.stop:
			}
			m.current.Store(nil)
		}
		// 先结算并结束旧代，再决定复用连接或重建。
		drain, cancel := context.WithTimeout(context.Background(), cfg.IOTimeout+cfg.ConfirmTimeout)
		err = p.Close(drain)
		cancel()
		if err != nil {
			// 独占套接字的主动关闭解除写及 Channel 关闭握手阻塞。
			_ = socket.Close()
			<-p.done
			conn, socket = nil, nil
		}
		if m.ctx.Err() != nil {
			if conn != nil {
				_ = conn.CloseDeadline(time.Now().Add(cfg.IOTimeout))
			}
			return
		}
		backoff = minBackoff
		waitRecovery(m.ctx, backoff)
	}
}

func (m *PublisherManager) openSession(parent context.Context, conn *amqp.Connection, socket net.Conn, cfg RecoveryConfig, gen uint64) (*AsyncPublisher, error) {
	if err := socket.SetDeadline(time.Now().Add(cfg.IOTimeout)); err != nil {
		return nil, err
	}
	interrupt := context.AfterFunc(m.ctx, func() { _ = socket.Close() })
	defer interrupt()
	defer func() { _ = socket.SetDeadline(time.Time{}) }()
	ch, err := conn.Channel()
	if err != nil {
		return nil, err
	}
	// 恢复只被动核对交换机。队列和绑定由拓扑所有者管理。
	if err = ch.ExchangeDeclarePassive(Exchange, "direct", true, false, false, false, nil); err != nil {
		return nil, err
	}
	return newAsyncOnChannel(parent, ch, cfg.Window, cfg.ConfirmTimeout, gen)
}

func waitRecovery(ctx context.Context, delay time.Duration) {
	// 在上限内抖动，避免多个调用者在同一时刻拨号。
	t := time.NewTimer(delay/2 + time.Duration(rand.Int64N(int64(delay/2)+1)))
	defer t.Stop()
	select {
	case <-t.C:
	case <-ctx.Done():
	}
}
