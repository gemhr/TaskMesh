package broker

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gemhr/TaskMesh/internal/platform/journal"
	"github.com/gemhr/TaskMesh/internal/platform/observability"
	amqp "github.com/rabbitmq/amqp091-go"
)

type ReceiptJournal interface {
	ReceiveBatch(context.Context, int64, []journal.Input) ([]journal.Result, journal.BatchStats, error)
	ExecutorID() string
	VolumeID() string
}

type ConsumerSession struct {
	ExecutorID, VolumeID string
	Epoch                int64
}

type ConsumerConfig struct {
	Prefetch, Batch                    int
	BatchWait, IOTimeout, DrainTimeout time.Duration
}

func DefaultConsumerConfig() ConsumerConfig {
	return ConsumerConfig{Prefetch: 128, Batch: 64, BatchWait: 2 * time.Millisecond, IOTimeout: 3 * time.Second, DrainTimeout: 8 * time.Second}
}

type ConsumerStats struct {
	ConnectionGeneration, ChannelGeneration                                                 uint64
	Delivered, Stored, Duplicates, AckCalls, AckErrors, AckUncertain, Requeued, Redelivered int
	Transactions, SQL, PeakBatch, PeakAck, PeakBodyBytes, Busy, StorageRetries              int
	CommitTime                                                                              time.Duration
	Ready                                                                                   bool
	Batches                                                                                 map[int]int
	ReceiptMicros, AckMicros                                                                [3]int
	DialAttempts                                                                            uint64
	FirstDelivery, LastCommit, LastAck                                                      time.Time
}

type PauseError struct {
	Reason, MessageID string
	Cause             error
}

func (e *PauseError) Error() string {
	return fmt.Sprintf("消费已暂停 (%s)，消息 %q", e.Reason, e.MessageID)
}
func (e *PauseError) Unwrap() error { return e.Cause }

type Consumer struct {
	store                ReceiptJournal
	session              ConsumerSession
	cfg                  ConsumerConfig
	running              atomic.Bool
	mu                   sync.Mutex
	stats                ConsumerStats
	receiptHist, ackHist [4096]int
	channelOpened        func(*amqp.Channel)
}

func NewConsumer(store ReceiptJournal, session ConsumerSession, cfg ConsumerConfig) (*Consumer, error) {
	if store == nil || !executorID.MatchString(session.ExecutorID) || session.Epoch <= 0 ||
		store.ExecutorID() != session.ExecutorID || session.VolumeID == "" || store.VolumeID() != session.VolumeID ||
		cfg.Batch < 1 || cfg.Batch > journal.MaxBatch || cfg.Prefetch < cfg.Batch || cfg.Prefetch > 256 ||
		cfg.BatchWait <= 0 || cfg.BatchWait > time.Second || cfg.IOTimeout <= 0 || cfg.IOTimeout > 30*time.Second || cfg.DrainTimeout <= 0 || cfg.DrainTimeout > time.Minute {
		return nil, errors.New("无效消费配置、会话或 Journal 卷")
	}
	return &Consumer{store: store, session: session, cfg: cfg, stats: ConsumerStats{Batches: map[int]int{}}}, nil
}

func (c *Consumer) Status() ConsumerStats {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.stats
	s.Batches = make(map[int]int, len(c.stats.Batches))
	for k, v := range c.stats.Batches {
		s.Batches[k] = v
	}
	s.ReceiptMicros, s.AckMicros = consumerQuantiles(c.receiptHist[:]), consumerQuantiles(c.ackHist[:])
	return s
}

func (c *Consumer) update(fn func(*ConsumerStats)) { c.mu.Lock(); defer c.mu.Unlock(); fn(&c.stats) }

// Run 只拥有消费连接和 Channel。调用方在 Run 退出后负责关闭 Journal。
// 暂停是本次会话的终态；上层获得真实裁决后才可发起下一次 Run。
func (c *Consumer) Run(ctx context.Context) error {
	return c.RunAuthorized(ctx, context.Background())
}

// RunAuthorized 在失去中心会话时停止排空资格，包括尚未发送的 ACK。
func (c *Consumer) RunAuthorized(ctx, authority context.Context) error {
	if err := authority.Err(); err != nil {
		return err
	}
	work, cancelWork := context.WithCancel(ctx)
	defer cancelWork()
	ctx = work
	if !c.running.CompareAndSwap(false, true) {
		return errors.New("Consumer 已运行")
	}
	defer c.running.Store(false)
	drain, stop := context.WithCancel(context.WithoutCancel(ctx))
	defer stop()
	stopAuthority := context.AfterFunc(authority, func() { stop(); cancelWork() })
	defer stopAuthority()
	timerStarted := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			t := time.NewTimer(c.cfg.DrainTimeout)
			defer t.Stop()
			select {
			case <-t.C:
				stop()
			case <-drain.Done():
			}
		case <-drain.Done():
		}
		close(timerStarted)
	}()
	defer func() { stop(); <-timerStarted }()
	var conn *amqp.Connection
	var socket net.Conn
	defer func() {
		if conn != nil && !conn.IsClosed() && drain.Err() == nil {
			_ = conn.CloseDeadline(time.Now().Add(c.cfg.IOTimeout))
		}
		if socket != nil {
			_ = socket.Close()
		}
	}()
	failures := 0
	for ctx.Err() == nil {
		if failures >= 8 {
			return &PauseError{Reason: "transport_retry_exhausted"}
		}
		if conn == nil || conn.IsClosed() {
			if socket != nil {
				_ = socket.Close()
			}
			var err error
			c.update(func(s *ConsumerStats) { s.DialAttempts++ })
			conn, socket, err = dialSocket(ctx, c.cfg.IOTimeout)
			if err != nil {
				failures++
				waitRecovery(ctx, consumerBackoff(failures))
				continue
			}
			c.update(func(s *ConsumerStats) { s.ConnectionGeneration++ })
		}
		before := c.ackProgress()
		err := c.consumeChannel(ctx, drain, authority, conn, socket)
		if ctx.Err() != nil && drain.Err() != nil {
			return &PauseError{Reason: "drain_timeout", Cause: drain.Err()}
		}
		var paused *PauseError
		if errors.As(err, &paused) || ctx.Err() != nil {
			return err
		}
		if c.ackProgress() != before {
			failures = 0
		}
		failures++
		waitRecovery(ctx, consumerBackoff(failures))
	}
	return nil
}

func consumerBackoff(failures int) time.Duration {
	return min(100*time.Millisecond<<min(failures, 5), 3*time.Second)
}

func (c *Consumer) ackProgress() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stats.AckCalls
}

type deliveryBatch struct {
	delivery amqp.Delivery
	at       time.Time
}

func (c *Consumer) consumeChannel(ctx, drain, authority context.Context, conn *amqp.Connection, socket net.Conn) error {
	interrupt := context.AfterFunc(drain, func() { _ = socket.Close() })
	defer interrupt()
	if err := socket.SetReadDeadline(time.Now().Add(c.cfg.IOTimeout)); err != nil {
		return err
	}
	ch, err := conn.Channel()
	if err != nil {
		_ = socket.Close()
		return err
	}
	defer func() {
		_ = socket.SetReadDeadline(time.Now().Add(c.cfg.IOTimeout))
		if err := ch.Close(); err != nil && !errors.Is(err, amqp.ErrClosed) {
			_ = socket.Close()
		}
		_ = socket.SetReadDeadline(time.Time{})
	}()
	queue := "taskmesh.executor." + c.session.ExecutorID + ".commands.v1"
	if _, err = ch.QueueInspect(queue); err != nil {
		return err
	}
	if err = ch.Qos(c.cfg.Prefetch, 0, false); err != nil {
		return err
	}
	closed := ch.NotifyClose(make(chan *amqp.Error, 1))
	cancelled := ch.NotifyCancel(make(chan string, 1))
	const tag = "taskmesh-journal"
	in, err := ch.Consume(queue, tag, false, false, false, false, nil)
	if err != nil {
		return err
	}
	if err = socket.SetReadDeadline(time.Time{}); err != nil {
		return err
	}
	c.update(func(s *ConsumerStats) { s.ChannelGeneration++; s.Ready = true })
	defer c.update(func(s *ConsumerStats) { s.Ready = false })
	if c.channelOpened != nil {
		c.channelOpened(ch)
	}
	batch := make([]deliveryBatch, 0, c.cfg.Batch)
	bytes := 0
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	var tick <-chan time.Time
	stopping := ctx.Done()
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		if timer != nil {
			timer.Stop()
		}
		tick = nil
		err := c.writeBatch(drain, authority, ch, batch)
		clear(batch)
		batch = batch[:0]
		bytes = 0
		return err
	}
	cancelSubscription := func() error {
		timer := time.AfterFunc(c.cfg.IOTimeout, func() { _ = socket.Close() })
		defer timer.Stop()
		return ch.Cancel(tag, false)
	}
	for {
		select {
		case <-drain.Done():
			return drain.Err()
		case <-closed:
			return amqp.ErrClosed
		case <-cancelled:
			return errors.New("RabbitMQ 取消订阅")
		case <-stopping:
			stopping = nil
			if err := cancelSubscription(); err != nil {
				return err
			}
		case <-tick:
			if err := flush(); err != nil {
				return c.finishPause(err, ch, in, cancelSubscription, stopping == nil)
			}
		case d, ok := <-in:
			if !ok {
				if stopping != nil {
					return amqp.ErrClosed
				}
				return c.finishPause(flush(), ch, in, cancelSubscription, true)
			}
			batch = append(batch, deliveryBatch{d, time.Now()})
			bytes += len(d.Body)
			c.update(func(s *ConsumerStats) {
				s.Delivered++
				if s.FirstDelivery.IsZero() {
					s.FirstDelivery = batch[len(batch)-1].at
				}
				if d.Redelivered {
					s.Redelivered++
				}
				s.PeakBatch = max(s.PeakBatch, len(batch))
				s.PeakBodyBytes = max(s.PeakBodyBytes, bytes)
			})
			// 超限消息只保留到本次裁决，避免累积多个超限包体。
			if len(batch) == c.cfg.Batch || len(d.Body) > journal.MaxBodyBytes {
				if err := flush(); err != nil {
					return c.finishPause(err, ch, in, cancelSubscription, stopping == nil)
				}
			} else if len(batch) == 1 {
				if timer == nil {
					timer = time.NewTimer(c.cfg.BatchWait)
				} else {
					timer.Reset(c.cfg.BatchWait)
				}
				tick = timer.C
			}
		}
	}
}

type pausedBatch struct {
	*PauseError
	unacked []amqp.Delivery
}

func (e *pausedBatch) Unwrap() error { return e.PauseError }

func (c *Consumer) finishPause(err error, ch *amqp.Channel, in <-chan amqp.Delivery, cancel func() error, alreadyCancelled bool) error {
	var p *pausedBatch
	if !errors.As(err, &p) {
		return err
	}
	if !alreadyCancelled {
		if e := cancel(); e != nil {
			p.Cause = errors.Join(p.Cause, e)
			return p
		}
	}
	requeue := func(d amqp.Delivery) error {
		if e := ch.Nack(d.DeliveryTag, false, true); e != nil {
			return e
		}
		c.update(func(s *ConsumerStats) { s.Requeued++ })
		return nil
	}
	for _, d := range p.unacked {
		if e := requeue(d); e != nil {
			p.Cause = errors.Join(p.Cause, e)
			return p
		}
	}
	for d := range in {
		if e := requeue(d); e != nil {
			p.Cause = errors.Join(p.Cause, e)
			return p
		}
	}
	return p
}

func (c *Consumer) writeBatch(ctx, authority context.Context, ch *amqp.Channel, batch []deliveryBatch) error {
	m := observability.From(ctx)
	m.Event("consumer_delivery", "received", len(batch))
	inputs := make([]journal.Input, 0, len(batch))
	indices := make([]int, 0, len(batch))
	blocked := make([]amqp.Delivery, 0, len(batch))
	var pause *PauseError
	setPause := func(reason, id string, cause error) {
		if pause == nil {
			pause = &PauseError{reason, id, cause}
		}
	}
	for i, b := range batch {
		d := b.delivery
		if reason := c.rejectReason(d); reason != "" {
			blocked = append(blocked, d)
			setPause(reason, d.MessageId, nil)
			continue
		}
		inputs = append(inputs, journal.Input{MessageID: d.MessageId, Body: d.Body})
		indices = append(indices, i)
	}
	if len(inputs) > 0 {
		var results []journal.Result
		var err error
		for attempt := 0; attempt < 3; attempt++ {
			var stats journal.BatchStats
			results, stats, err = c.store.ReceiveBatch(ctx, c.session.Epoch, inputs)
			c.update(func(s *ConsumerStats) {
				s.Transactions += stats.Transactions
				s.SQL += stats.SQL
				s.CommitTime += stats.CommitTime
				if errors.Is(err, journal.ErrBusy) {
					s.Busy++
				}
				if attempt > 0 {
					s.StorageRetries++
				}
			})
			if err == nil || !errors.Is(err, journal.ErrBusy) || ch.IsClosed() || ctx.Err() != nil {
				break
			}
			if attempt < 2 {
				waitRecovery(ctx, consumerBackoff(attempt))
			}
		}
		if err != nil {
			m.Event("consumer_journal", "error", len(indices))
			for _, i := range indices {
				blocked = append(blocked, batch[i].delivery)
			}
			setPause("journal_unavailable", inputs[0].MessageID, err)
		} else {
			if len(results) != len(inputs) {
				for _, i := range indices {
					blocked = append(blocked, batch[i].delivery)
				}
				return &pausedBatch{&PauseError{Reason: "invalid_receipt_batch", MessageID: inputs[0].MessageID}, blocked}
			}
			settled := time.Now()
			c.update(func(s *ConsumerStats) { s.Batches[len(results)]++ })
			valid := make([]int, 0, len(results))
			staleSession := false
			for _, r := range results {
				if r.Status == journal.FutureEpoch {
					staleSession = true
					pause = &PauseError{Reason: string(r.Status), MessageID: r.MessageID}
					break
				}
			}
			historical := make([]bool, len(results))
			if checker, ok := c.store.(interface {
				HistoricalAck(context.Context, string) (bool, error)
			}); ok && !staleSession {
				for k, r := range results {
					if r.Status != journal.NeedsReconcile || r.MessageID != inputs[k].MessageID {
						continue
					}
					allowed, err := checker.HistoricalAck(ctx, r.MessageID)
					if err != nil {
						setPause("historical_disposition_unavailable", r.MessageID, err)
					} else {
						historical[k] = allowed
					}
				}
			}
			c.mu.Lock()
			for k, r := range results {
				b := batch[indices[k]]
				if (!r.AckEligible() && !historical[k]) || r.MessageID != b.delivery.MessageId {
					blocked = append(blocked, b.delivery)
					reason := string(r.Status)
					if r.MessageID != b.delivery.MessageId {
						reason = "receipt_identity_mismatch"
					}
					setPause(reason, b.delivery.MessageId, nil)
					continue
				}
				if staleSession {
					blocked = append(blocked, b.delivery)
				} else {
					valid = append(valid, indices[k])
				}
				if r.Status == journal.Stored {
					m.Event("consumer_journal", "stored", 1)
					c.stats.Stored++
				} else {
					c.stats.Duplicates++
					m.Event("consumer_journal", "replayed", 1)
				}
				observeMicros(c.receiptHist[:], settled.Sub(b.at))
			}
			c.stats.PeakAck = max(c.stats.PeakAck, len(valid))
			if len(valid) > 0 {
				c.stats.LastCommit = settled
			}
			c.mu.Unlock()
			for _, i := range valid {
				b := batch[i]
				// ACK 始终绑定原 Channel，即使下一代复用相同 delivery tag。
				if ch.IsClosed() || ctx.Err() != nil || authority.Err() != nil {
					return amqp.ErrClosed
				}
				if err = ch.Ack(b.delivery.DeliveryTag, false); err != nil {
					m.Event("consumer_ack", "error", 1)
					c.update(func(s *ConsumerStats) { s.AckErrors++; s.AckUncertain++ })
					return err
				}
				c.mu.Lock()
				c.stats.AckCalls++
				m.Event("consumer_ack", "sent", 1)
				c.stats.LastAck = time.Now()
				observeMicros(c.ackHist[:], time.Since(settled))
				c.mu.Unlock()
			}
		}
	}
	if pause != nil {
		return &pausedBatch{pause, blocked}
	}
	return nil
}

func (c *Consumer) rejectReason(d amqp.Delivery) string {
	if d.Exchange != Exchange || d.RoutingKey != c.session.ExecutorID || d.ContentType != "application/json" ||
		d.DeliveryMode != amqp.Persistent || d.MessageId == "" {
		return "invalid_amqp_properties"
	}
	if len(d.Body) > journal.MaxBodyBytes {
		return "oversize_body"
	}
	switch v := d.Headers["x-delivery-count"].(type) {
	case int64:
		if v >= 10 {
			return "delivery_count_guard"
		}
	case int32:
		if v >= 10 {
			return "delivery_count_guard"
		}
	}
	return ""
}

func observeMicros(hist []int, d time.Duration) {
	hist[min(int(d.Microseconds()/100), len(hist)-1)]++
}
func consumerQuantiles(hist []int) (values [3]int) {
	count := 0
	for _, n := range hist {
		count += n
	}
	if count == 0 {
		return
	}
	for j, p := range []int{50, 95, 99} {
		target := (count*p + 99) / 100
		sum := 0
		for i, n := range hist {
			sum += n
			if sum >= target {
				values[j] = i * 100
				break
			}
		}
	}
	return
}
