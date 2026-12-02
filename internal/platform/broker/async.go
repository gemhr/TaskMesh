package broker

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

type PublishStatus string

const (
	NotSent    PublishStatus = "NOT_SENT"
	Routed     PublishStatus = "ROUTED"
	Unroutable PublishStatus = "UNROUTABLE"
	Nacked     PublishStatus = "NACK"
	Unknown    PublishStatus = "UNKNOWN"
)

type PublishRequest struct {
	MessageID, Exchange, RoutingKey string
	Body                            []byte
}

type PublishResult struct {
	Slot                                       int
	MessageID                                  string
	ConnectionGeneration, Generation, Sequence uint64
	Status                                     PublishStatus
	Confirmed, Ack                             bool
	ReturnCode                                 uint16
	Latency                                    time.Duration
	Err                                        error
}

type AsyncPublisher struct {
	inputs                           chan submission
	stop, done                       chan struct{}
	stopOnce                         sync.Once
	peak                             atomic.Int32
	connectionGeneration, generation uint64
	wiring                           asyncWiring
}

type submission struct {
	ctx     context.Context
	request PublishRequest
	result  chan PublishResult
}

type pendingPublish struct {
	submission
	started    time.Time
	returnCode uint16
}

var generation atomic.Uint64
var ErrPublisherClosed = errors.New("发布会话已关闭")
var ErrDuplicateInFlight = errors.New("消息 ID 已在途")

// NewAsyncPublisher 创建专用 Channel，连接生命周期由调用方管理。
// 确认排序及通知缓冲的证明依赖冻结的 amqp091-go v1.17.0。
func NewAsyncPublisher(ctx context.Context, conn *amqp.Connection, window int, timeout time.Duration) (*AsyncPublisher, error) {
	if window < 1 || window > 512 || timeout <= 0 || timeout > confirmTimeout {
		return nil, errors.New("无效的在途窗口或确认超时")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	ch, err := conn.Channel()
	if err != nil {
		return nil, err
	}
	return newAsyncOnChannel(ctx, ch, window, timeout, 0)
}

func newAsyncOnChannel(ctx context.Context, ch *amqp.Channel, window int, timeout time.Duration, connectionGeneration uint64) (*AsyncPublisher, error) {
	return newAsyncWired(ctx, ch, window, timeout, connectionGeneration, asyncWiring{})
}

func newAsyncWired(ctx context.Context, ch *amqp.Channel, window int, timeout time.Duration, connectionGeneration uint64, wiring asyncWiring) (*AsyncPublisher, error) {
	if err := ch.Confirm(false); err != nil {
		_ = ch.Close()
		return nil, err
	}
	confirms := ch.NotifyPublish(make(chan amqp.Confirmation, window))
	returns := ch.NotifyReturn(make(chan amqp.Return, window))
	closed := ch.NotifyClose(make(chan *amqp.Error, 1))
	return startAsyncWired(ctx, window, timeout, confirms, returns, closed, func(ctx context.Context, r PublishRequest) error {
		return ch.PublishWithContext(ctx, r.Exchange, r.RoutingKey, true, false, amqp.Publishing{
			MessageId: r.MessageID, Body: r.Body, ContentType: "application/json", DeliveryMode: amqp.Persistent,
		})
	}, func() { _ = ch.Close() }, connectionGeneration, wiring), nil
}

// Submit 允许多调用方并发。ctx 只约束接纳，接纳后由会话或确认超时结算。
// 调用方保持 Body 不变直至收到结果；返回的单元素收据可以无人读取。
func (p *AsyncPublisher) Submit(ctx context.Context, request PublishRequest) (<-chan PublishResult, error) {
	return submitRequest(ctx, request, p.inputs, p.stop)
}

func submitRequest(ctx context.Context, request PublishRequest, inputs chan<- submission, stop <-chan struct{}) (<-chan PublishResult, error) {
	if request.MessageID == "" || len(request.MessageID) > 255 || request.Exchange == "" || len(request.Exchange) > 255 ||
		request.RoutingKey == "" || len(request.RoutingKey) > 255 || len(request.Body) == 0 {
		return nil, errors.New("无效的发布请求")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	receipt := make(chan PublishResult, 1)
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-stop:
		return nil, ErrPublisherClosed
	case inputs <- submission{ctx: ctx, request: request, result: receipt}:
		return receipt, nil
	}
}

// Close 停止接受新请求并排空已发送消息。ctx 只限制调用方等待。
func (p *AsyncPublisher) Close(ctx context.Context) error {
	p.stopOnce.Do(func() { close(p.stop) })
	select {
	case <-p.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *AsyncPublisher) PeakInFlight() int { return int(p.peak.Load()) }

type asyncWiring struct {
	input   chan submission
	slot    int
	active  func(int)
	stopped func()
}

func startAsync(ctx context.Context, window int, timeout time.Duration,
	confirms <-chan amqp.Confirmation, returns <-chan amqp.Return, closed <-chan *amqp.Error,
	publish func(context.Context, PublishRequest) error, cleanup func(), connectionGeneration uint64) *AsyncPublisher {
	return startAsyncWired(ctx, window, timeout, confirms, returns, closed, publish, cleanup, connectionGeneration, asyncWiring{})
}
func startAsyncWired(ctx context.Context, window int, timeout time.Duration,
	confirms <-chan amqp.Confirmation, returns <-chan amqp.Return, closed <-chan *amqp.Error,
	publish func(context.Context, PublishRequest) error, cleanup func(), connectionGeneration uint64, wiring asyncWiring) *AsyncPublisher {

	p := &AsyncPublisher{inputs: make(chan submission), stop: make(chan struct{}), done: make(chan struct{}), connectionGeneration: connectionGeneration, generation: generation.Add(1), wiring: wiring}
	if wiring.input != nil {
		p.inputs = wiring.input
	}
	go func() {
		defer close(p.done)
		defer cleanup()
		p.run(ctx, window, timeout, confirms, returns, closed, publish)
		p.stopOnce.Do(func() { close(p.stop) })
		if wiring.stopped != nil {
			wiring.stopped()
		}
	}()
	return p
}

func (p *AsyncPublisher) run(ctx context.Context, window int, timeout time.Duration,
	confirms <-chan amqp.Confirmation, returns <-chan amqp.Return, closed <-chan *amqp.Error,
	publish func(context.Context, PublishRequest) error) {
	pending := make(map[uint64]pendingPublish, window)
	ids := make(map[string]uint64, window)
	next, oldest := uint64(1), uint64(1)
	settle := func(item submission, sequence uint64, result PublishResult) {
		result.Slot = p.wiring.slot
		if sequence != 0 && p.wiring.active != nil {
			p.wiring.active(-1)
		}
		result.MessageID, result.ConnectionGeneration, result.Generation, result.Sequence = item.request.MessageID, p.connectionGeneration, p.generation, sequence
		item.result <- result
		close(item.result)
	}
	terminal := ErrPublisherClosed
	defer func() {
		// SDK 关闭确认流前提交 NotifyClose；保留协议原因供调用方诊断。
		select {
		case err := <-closed:
			if err != nil {
				terminal = errors.Join(terminal, err)
			}
		default:
		}
		for seq, item := range pending {
			settle(item.submission, seq, PublishResult{Status: Unknown, Err: errors.Join(ErrUnknown, terminal), Latency: time.Since(item.started), ReturnCode: item.returnCode})
		}
	}()
	acceptReturn := func(r amqp.Return) bool {
		seq, ok := ids[r.MessageId]
		if !ok {
			return false
		}
		item := pending[seq]
		if item.returnCode != 0 || r.ReplyCode == 0 {
			return false
		}
		item.returnCode = r.ReplyCode
		pending[seq] = item
		return true
	}
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()
	stop := p.stop
	for {
		if err := ctx.Err(); err != nil {
			terminal = err
			return
		}
		var input <-chan submission
		if stop == nil && len(pending) == 0 {
			return
		}
		if stop != nil && len(pending) < window {
			input = p.inputs
		}
		var timeoutC <-chan time.Time
		if len(pending) > 0 {
			left := time.Until(pending[oldest].started.Add(timeout))
			if left <= 0 {
				terminal = context.DeadlineExceeded
				return
			}
			timer.Reset(left)
			timeoutC = timer.C
		}
		select {
		case <-ctx.Done():
			terminal = ctx.Err()
			return
		case <-timeoutC:
			terminal = context.DeadlineExceeded
			return
		case err, ok := <-closed:
			if ok && err != nil {
				terminal = err
			}
			return
		case <-stop:
			stop = nil
		case item := <-input:
			select {
			case <-p.stop:
				settle(item, 0, PublishResult{Status: NotSent, Err: ErrPublisherClosed})
				stop = nil
			default:
				if err := errors.Join(item.ctx.Err(), ctx.Err()); err != nil {
					settle(item, 0, PublishResult{Status: NotSent, Err: err})
				} else if _, exists := ids[item.request.MessageID]; exists {
					settle(item, 0, PublishResult{Status: NotSent, Err: ErrDuplicateInFlight})
				} else {
					seq := next
					next++
					ids[item.request.MessageID] = seq
					pending[seq] = pendingPublish{submission: item, started: time.Now()}
					if p.wiring.active != nil {
						p.wiring.active(1)
					}
					if n := int32(len(pending)); n > p.peak.Load() {
						p.peak.Store(n)
					}
					if err := publish(ctx, item.request); err != nil {
						terminal = err
						return
					}
				}
			}
		case ret, ok := <-returns:
			if !ok || !acceptReturn(ret) {
				terminal = errors.New("Return 缺失或 ID 不匹配")
				return
			}
		case confirm, ok := <-confirms:
			if !ok || confirm.DeliveryTag != oldest || len(pending) == 0 {
				terminal = errors.New("Confirm 缺失或序号不匹配")
				return
			}
			// 冻结客户端在读取 Confirm 帧之前，已将此前 Return 同步写入足量缓冲。
			// 同一消息最多占用每个通知缓冲一格，释放窗口之前必先处理其 Return。
		drain:
			for {
				select {
				case ret, open := <-returns:
					if !open || !acceptReturn(ret) {
						terminal = errors.New("Return 流关闭或 ID 不匹配")
						return
					}
				default:
					break drain
				}
			}
			// 同时可读的关闭通知优先于尚未结算的确认。
			select {
			case err := <-closed:
				if err != nil {
					terminal = err
				}
				return
			default:
			}
			item := pending[oldest]
			elapsed := time.Since(item.started)
			if elapsed >= timeout {
				terminal = context.DeadlineExceeded
				return
			}
			if err := ctx.Err(); err != nil {
				terminal = err
				return
			}
			result := PublishResult{Status: Routed, Confirmed: true, Ack: confirm.Ack, ReturnCode: item.returnCode, Latency: elapsed}
			switch {
			case item.returnCode != 0:
				result.Status, result.Err = Unroutable, ErrUnroutable
			case !confirm.Ack:
				result.Status, result.Err = Nacked, ErrNack
			}
			delete(pending, oldest)
			delete(ids, item.request.MessageID)
			settle(item.submission, oldest, result)
			oldest++
		}
		timer.Stop()
	}
}
