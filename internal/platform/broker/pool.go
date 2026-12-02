package broker

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

type PoolConfig struct {
	Connections, Channels, Window, GlobalWindow int
	ConfirmTimeout, IOTimeout                   time.Duration
}

type PoolSlotStatus struct {
	Slot, Connection, Window, InFlight, Peak int
	Writes                                   uint64
	ConnectionGeneration, ChannelGeneration  uint64
	Ready                                    bool
}

type PoolStatus struct {
	InFlight, Peak int
	Slots          []PoolSlotStatus
	DialAttempts   []uint64
}

type poolSlot struct {
	window, connection int
	current            atomic.Pointer[AsyncPublisher]
	active, peak       atomic.Int32
	writes             atomic.Uint64
}

// PublishPool 按固定连接分配 Channel，空闲 Channel Owner 竞争同一无缓冲入口。
type PublishPool struct {
	ctx                 context.Context
	cancel              context.CancelFunc
	done                chan struct{}
	input               chan submission
	slots               []poolSlot
	attempts            []atomic.Uint64
	active, peak, ready atomic.Int32
}

func NewPublishPool(parent context.Context, cfg PoolConfig) (*PublishPool, error) {
	if cfg.Connections < 1 || cfg.Connections > cfg.Channels || cfg.Channels > 32 || cfg.Window < 1 || cfg.Window > 512 ||
		cfg.GlobalWindow < cfg.Channels || cfg.GlobalWindow > cfg.Channels*cfg.Window ||
		cfg.IOTimeout <= 0 || cfg.ConfirmTimeout <= 0 || cfg.ConfirmTimeout > confirmTimeout {
		return nil, errors.New("无效的连接、Channel、预算或期限")
	}
	if err := parent.Err(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(parent)
	p := &PublishPool{ctx: ctx, cancel: cancel, done: make(chan struct{}), input: make(chan submission),
		slots: make([]poolSlot, cfg.Channels), attempts: make([]atomic.Uint64, cfg.Connections)}
	groups := make([][]int, cfg.Connections)
	for i := range p.slots {
		slot := &p.slots[i]
		slot.window = cfg.GlobalWindow / cfg.Channels
		if i < cfg.GlobalWindow%cfg.Channels {
			slot.window++
		}
		slot.connection = i % cfg.Connections
		groups[slot.connection] = append(groups[slot.connection], i)
	}
	go func() {
		defer close(p.done)
		var owners sync.WaitGroup
		for i, group := range groups {
			owners.Go(func() { p.connectionOwner(parent, cfg, i, group) })
		}
		owners.Wait()
	}()
	return p, nil
}

// Submit 无待发布队列。已有等待受调用方 Context 和池关闭约束。
func (p *PublishPool) Submit(ctx context.Context, r PublishRequest) (<-chan PublishResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if p.ctx.Err() != nil {
		return nil, ErrPublisherClosed
	}
	if p.ready.Load() == 0 {
		return nil, ErrRecovering
	}
	return submitRequest(ctx, r, p.input, p.ctx.Done())
}

func (p *PublishPool) Status() PoolStatus {
	state := PoolStatus{InFlight: int(p.active.Load()), Peak: int(p.peak.Load()),
		Slots: make([]PoolSlotStatus, len(p.slots)), DialAttempts: make([]uint64, len(p.attempts))}
	for i := range p.attempts {
		state.DialAttempts[i] = p.attempts[i].Load()
	}
	for i := range p.slots {
		slot := &p.slots[i]
		s := &state.Slots[i]
		*s = PoolSlotStatus{Slot: i, Connection: slot.connection, Window: slot.window, InFlight: int(slot.active.Load()),
			Peak: int(slot.peak.Load()), Writes: slot.writes.Load()}
		if session := slot.current.Load(); session != nil && p.ctx.Err() == nil {
			select {
			case <-session.stop:
			default:
				s.Ready = true
				s.ConnectionGeneration, s.ChannelGeneration = session.connectionGeneration, session.generation
			}
		}
	}
	return state
}

func (p *PublishPool) Close(ctx context.Context) error {
	p.cancel()
	select {
	case <-p.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func updatePeak(peak *atomic.Int32, n int32) {
	for old := peak.Load(); n > old; old = peak.Load() {
		if peak.CompareAndSwap(old, n) {
			return
		}
	}
}

func (p *PublishPool) connectionOwner(parent context.Context, cfg PoolConfig, index int, group []int) {
	backoff := 100 * time.Millisecond
	for p.ctx.Err() == nil {
		p.attempts[index].Add(1)
		conn, socket, err := dialSocket(p.ctx, cfg.IOTimeout)
		if err == nil {
			p.serveConnection(parent, cfg, conn, socket, connectionGeneration.Add(1), group)
			_ = socket.Close()
		}
		waitRecovery(p.ctx, backoff)
		if err == nil {
			backoff = 100 * time.Millisecond
		} else {
			backoff = min(backoff*2, 2*time.Second)
		}
	}
}

func (p *PublishPool) serveConnection(parent context.Context, cfg PoolConfig, conn *amqp.Connection, socket net.Conn, generation uint64, group []int) {
	closed := conn.NotifyClose(make(chan *amqp.Error, 1))
	stopped := make(chan int, len(group))
	sessions := make([]*AsyncPublisher, len(group))
	// 同一 Connection Owner 先发出全部停止信号，再以同一截止时刻收拢。
	defer func() {
		for i, session := range sessions {
			if session == nil {
				continue
			}
			p.slots[group[i]].current.Store(nil)
			p.ready.Add(-1)
			session.stopOnce.Do(func() { close(session.stop) })
		}
		deadline, cancel := context.WithTimeout(context.Background(), cfg.IOTimeout+cfg.ConfirmTimeout)
		defer cancel()
		for _, session := range sessions {
			if session == nil {
				continue
			}
			if err := session.Close(deadline); err != nil {
				_ = socket.Close()
				<-session.done
			}
		}
		_ = conn.CloseDeadline(time.Now().Add(cfg.IOTimeout))
	}()
	open := func(i int) bool {
		attempt, cancel := context.WithTimeout(p.ctx, cfg.IOTimeout)
		defer cancel()
		// 不设置共享 Socket 的读期限。只有所属连接的建 Channel 操作超时时才升级。
		interrupt := context.AfterFunc(attempt, func() { _ = socket.Close() })
		defer interrupt()
		ch, err := conn.Channel()
		if err != nil {
			return false
		}
		if err = ch.ExchangeDeclarePassive(Exchange, "direct", true, false, false, false, nil); err != nil {
			return false
		}
		idx := group[i]
		slot := &p.slots[idx]
		session, err := newAsyncWired(parent, ch, slot.window, cfg.ConfirmTimeout, generation, asyncWiring{
			input: p.input, slot: idx, stopped: func() { stopped <- i },
			active: func(delta int) {
				active := p.active.Add(int32(delta))
				local := slot.active.Add(int32(delta))
				if delta > 0 {
					slot.writes.Add(1)
					updatePeak(&p.peak, active)
					updatePeak(&slot.peak, local)
				}
			},
		})
		if err != nil {
			return false
		}
		sessions[i] = session
		slot.current.Store(session)
		p.ready.Add(1)
		return true
	}
	for i := range sessions {
		if p.ctx.Err() != nil || !open(i) {
			return
		}
	}
	for {
		select {
		case <-p.ctx.Done():
			return
		case <-closed:
			return
		case i := <-stopped:
			session := sessions[i]
			deadline, cancel := context.WithTimeout(context.Background(), cfg.IOTimeout)
			err := session.Close(deadline)
			cancel()
			if err != nil {
				_ = socket.Close()
				return
			}
			p.ready.Add(-1)
			p.slots[group[i]].current.Store(nil)
			sessions[i] = nil
			if conn.IsClosed() || p.ctx.Err() != nil || !open(i) {
				return
			}
		}
	}
}
