package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/gemhr/TaskMesh/internal/controller/generation"
	"github.com/gemhr/TaskMesh/internal/platform/broker"
	"github.com/gemhr/TaskMesh/internal/platform/observability"
)

type DispatchStore interface {
	ClaimBatch(context.Context, string, int, time.Duration) ([]Claim, ClaimStats, error)
	SendWindows(context.Context, []Ownership) ([]time.Duration, error)
	SettleBatch(context.Context, []Observation) ([]Verdict, ClaimStats, error)
	ResolveBatch(context.Context, []Observation) ([]Verdict, error)
}

type DispatchPublisher interface {
	Submit(context.Context, broker.PublishRequest) (<-chan broker.PublishResult, error)
	Status() broker.PoolStatus
}

type DispatchConfig struct {
	Owner                                                          string
	Budget, ClaimBatch, SettlementBatch, ReceiptWorkers            int
	Lease, SendReserve, SettlementWait, IdleDelay, ShutdownTimeout time.Duration
	StopWhenIdle                                                   bool
	InputDone                                                      <-chan struct{}
	ClaimCoalesce                                                  time.Duration
}

func DefaultDispatchConfig(owner string) DispatchConfig {
	return DispatchConfig{Owner: owner, Budget: 256, ClaimBatch: 250, SettlementBatch: 64, ReceiptWorkers: 256,
		Lease: 30 * time.Second, SendReserve: 8 * time.Second, SettlementWait: 5 * time.Millisecond,
		IdleDelay: 25 * time.Millisecond, ShutdownTimeout: 8 * time.Second}
}

type Dispatcher struct {
	store     DispatchStore
	publisher DispatchPublisher
	cfg       DispatchConfig
	running   atomic.Bool
}

func NewDispatcher(store DispatchStore, publisher DispatchPublisher, cfg DispatchConfig) (*Dispatcher, error) {
	if store == nil || publisher == nil || len(cfg.Owner) == 0 || len(cfg.Owner) > 128 || !utf8.ValidString(cfg.Owner) ||
		cfg.Budget < 1 || cfg.Budget > 1024 || cfg.ClaimBatch < 1 || cfg.ClaimBatch > min(cfg.Budget, MaxBatch) ||
		cfg.SettlementBatch < 1 || cfg.SettlementBatch > min(cfg.Budget, MaxBatch) || cfg.ReceiptWorkers < 1 ||
		cfg.ReceiptWorkers > cfg.Budget || cfg.Lease > MaxLease || cfg.SendReserve < time.Millisecond ||
		cfg.Lease <= cfg.SendReserve || cfg.SettlementWait <= 0 || cfg.IdleDelay <= 0 || cfg.ShutdownTimeout <= 0 {
		return nil, errors.New("Outbox Dispatcher 配置无效")
	}
	return &Dispatcher{store: store, publisher: publisher, cfg: cfg}, nil
}

type DispatchStats struct {
	Claimed, Submitted, Routed, Published, Deferred, OwnershipLost, StateConflicts, AlreadyTerminal, HandedOff, ClaimUncertain int
	Claim, Settlement                                                                                                          ClaimStats
	SettlementErrors, Resolves, PreflightSQL                                                                                   int
	Outcomes                                                                                                                   map[string]int
	Active, Peak                                                                                                               int
	StagePeak                                                                                                                  map[string]int
	SettlementSizes                                                                                                            map[int]int
	ConfirmMillis, CompletionMillis                                                                                            [3]float64
	ClaimTime, SubmitTime, SettlementTime                                                                                      time.Duration
	Handoffs                                                                                                                   []Observation
	ClaimWithReceipts, SettleWithReceipts, ClaimWithSettlement                                                                 time.Duration
	ClaimSizes                                                                                                                 map[int]int
	PreflightTime                                                                                                              time.Duration
	AverageActive                                                                                                              float64
}

type dispatchStage int

const (
	reserved dispatchStage = iota
	queued
	submitting
	awaiting
	readyToSettle
	settling
	released
)

var stageNames = [...]string{"reserved", "claimed_pending", "submitting", "accepted_receipts", "ready_to_settle", "settling"}

type dispatchRun struct {
	mu                  sync.Mutex
	stats               DispatchStats
	stage               [released]int
	credits             int
	creditReady         chan struct{}
	confirm, completion [4096]int
	cause               error
	lastTransition      time.Time
	activeNanos         float64
}

var ErrRecoveryHandoff = errors.New("Outbox 本地处理已移交持久恢复")

// Run 只管理本次运行的 Worker。调用方在 Run 返回后关闭注入的发布池和 DB。
// 取消先停止认领和接纳，再排空已接纳收据。
func (d *Dispatcher) Run(ctx context.Context) (DispatchStats, error) {
	if !d.running.CompareAndSwap(false, true) {
		return DispatchStats{}, errors.New("Outbox Dispatcher 已运行")
	}
	defer d.running.Store(false)
	work, stop := context.WithCancel(ctx)
	defer stop()
	drain, cancelDrain := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelDrain()
	go func() {
		<-work.Done()
		timer := time.NewTimer(d.cfg.ShutdownTimeout)
		defer timer.Stop()
		select {
		case <-timer.C:
			cancelDrain()
		case <-drain.Done():
		}
	}()
	r := &dispatchRun{credits: d.cfg.Budget, creditReady: make(chan struct{}, 1)}
	r.stats.Outcomes = map[string]int{}
	r.stats.StagePeak = map[string]int{}
	r.stats.SettlementSizes = map[int]int{}
	r.stats.ClaimSizes = map[int]int{}
	started := time.Now()
	claims := make(chan claimBatch, d.cfg.Budget)
	receipts := make(chan pendingReceipt, d.cfg.Budget)
	outcomes := make(chan readyObservation, d.cfg.Budget)
	var producer, collectors sync.WaitGroup
	producer.Go(func() { defer close(claims); d.claimLoop(work, stop, r, claims) })
	producer.Go(func() { defer close(receipts); d.submitLoop(work, r, claims, receipts, outcomes) })
	for range d.cfg.ReceiptWorkers {
		collectors.Go(func() { d.collectLoop(drain, r, receipts, outcomes) })
	}
	go func() { producer.Wait(); collectors.Wait(); close(outcomes) }()
	d.settleLoop(drain, stop, r, outcomes)
	r.stats.AverageActive = r.activeNanos / float64(time.Since(started))
	r.stats.ConfirmMillis = percentiles(r.confirm[:])
	r.stats.CompletionMillis = percentiles(r.completion[:])
	if r.cause != nil {
		return r.stats, r.cause
	}
	if r.stats.HandedOff > 0 {
		return r.stats, ErrRecoveryHandoff
	}
	return r.stats, ctx.Err()
}

func (r *dispatchRun) move(from, to dispatchStage, n int) {
	if n == 0 {
		return
	}
	r.mu.Lock()
	r.moveLocked(from, to, n)
	if to == released {
		r.credits += n
	}
	r.mu.Unlock()
	if to == released {
		select {
		case r.creditReady <- struct{}{}:
		default:
		}
	}
}

func (r *dispatchRun) reserve(ctx context.Context, max int) int {
	for ctx.Err() == nil {
		r.mu.Lock()
		n := min(max, r.credits)
		if n > 0 {
			r.credits -= n
			r.moveLocked(released, reserved, n)
			r.mu.Unlock()
			return n
		}
		r.mu.Unlock()
		select {
		case <-ctx.Done():
			return 0
		case <-r.creditReady:
		}
	}
	return 0
}

func (r *dispatchRun) moveLocked(from, to dispatchStage, n int) {
	now := time.Now()
	if !r.lastTransition.IsZero() {
		elapsed := now.Sub(r.lastTransition)
		r.activeNanos += float64(elapsed) * float64(r.stats.Active)
		if r.stage[reserved] > 0 && r.stage[awaiting] > 0 {
			r.stats.ClaimWithReceipts += elapsed
		}
		if r.stage[settling] > 0 && r.stage[awaiting] > 0 {
			r.stats.SettleWithReceipts += elapsed
		}
		if r.stage[reserved] > 0 && r.stage[settling] > 0 {
			r.stats.ClaimWithSettlement += elapsed
		}
	}
	r.lastTransition = now
	if from == released {
		r.stats.Active += n
	} else {
		r.stage[from] -= n
	}
	if to == released {
		r.stats.Active -= n
	} else {
		r.stage[to] += n
		name := stageNames[to]
		r.stats.StagePeak[name] = max(r.stats.StagePeak[name], r.stage[to])
	}
	r.stats.Peak = max(r.stats.Peak, r.stats.Active)
}

func (r *dispatchRun) active() int { r.mu.Lock(); defer r.mu.Unlock(); return r.stats.Active }

func (r *dispatchRun) fail(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.cause == nil {
		r.cause = err
	}
}

func pause(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

func (d *Dispatcher) claimLoop(ctx context.Context, stop context.CancelFunc, r *dispatchRun, out chan<- claimBatch) {
	delay := d.cfg.IdleDelay
	for ctx.Err() == nil {
		state := d.publisher.Status()
		ready := false
		for _, s := range state.Slots {
			if s.Ready {
				ready = true
				break
			}
		}
		if !ready {
			pause(ctx, delay)
			delay = min(2*delay, time.Second)
			continue
		}
		if d.cfg.ClaimCoalesce > 0 {
			r.mu.Lock()
			small := r.credits < d.cfg.ClaimBatch/2
			r.mu.Unlock()
			if small {
				pause(ctx, d.cfg.ClaimCoalesce)
			}
		}
		n := r.reserve(ctx, d.cfg.ClaimBatch)
		if n == 0 {
			return
		}

		// 完成信号必须先于候选扫描。扫描期间可能仍有最后一批刚提交。
		finishBeforeScan := d.cfg.StopWhenIdle && inputFinished(d.cfg.InputDone)
		start := time.Now()
		m := observability.From(ctx)
		finish := m.Start("outbox_claim")
		claims, stats, err := d.store.ClaimBatch(ctx, d.cfg.Owner, n, d.cfg.Lease)
		if err == nil {
			finish("ok")
			m.Event("outbox_messages_claimed", "committed", len(claims))
		} else {
			finish("error")
		}
		r.mu.Lock()
		addStats(&r.stats.Claim, stats)
		r.stats.ClaimTime += time.Since(start)
		r.stats.Claimed += len(claims)
		r.stats.ClaimSizes[len(claims)]++
		if errors.Is(err, ErrCommitUnknown) {
			r.stats.ClaimUncertain += n
		}
		r.mu.Unlock()
		r.move(reserved, released, n-len(claims))
		r.move(reserved, queued, len(claims))
		if len(claims) > 0 {
			out <- claimBatch{claims: claims, at: time.Now()}
			delay = d.cfg.IdleDelay
		}
		if err != nil {
			if ctx.Err() == nil || errors.Is(err, ErrCommitUnknown) {
				r.fail(err)
			}
			stop()
			return
		}
		if len(claims) == 0 {
			if finishBeforeScan && stats.Candidates == 0 && r.active() == 0 {
				return
			}
			pause(ctx, delay)
			delay = min(2*delay, time.Second)
		}
	}
}

func inputFinished(done <-chan struct{}) bool {
	if done == nil {
		return true
	}
	select {
	case <-done:
		return true
	default:
		return false
	}
}

type claimBatch struct {
	claims []Claim
	at     time.Time
}

type dispatchItem struct {
	claim     Claim
	claimedAt time.Time
}
type pendingReceipt struct {
	item    dispatchItem
	receipt <-chan broker.PublishResult
	cancel  context.CancelFunc
}
type readyObservation struct {
	item        dispatchItem
	observation Observation
	latency     time.Duration
}

func (d *Dispatcher) submitLoop(ctx context.Context, r *dispatchRun, in <-chan claimBatch, receipts chan<- pendingReceipt, out chan<- readyObservation) {
	for bundle := range in {
		batch := bundle.claims
		keys := make([]Ownership, len(batch))
		for i, c := range batch {
			keys[i] = c.Ownership
		}
		start := time.Now()
		var windows []time.Duration
		var windowErr error
		if ctx.Err() == nil {
			windows, windowErr = d.store.SendWindows(ctx, keys)
			r.mu.Lock()
			r.stats.PreflightSQL++
			r.stats.PreflightTime += time.Since(start)
			r.mu.Unlock()
		}
		for i, c := range batch {
			item := dispatchItem{c, bundle.at}
			r.move(queued, submitting, 1)
			o := Observation{Ownership: c.Ownership, Outcome: ObservedRejected}
			switch {
			case ctx.Err() != nil:
				o.Reason = "dispatcher_stopping"
			case windowErr != nil:
				o.Reason = "preflight_unavailable"
			case time.Since(start)+d.cfg.SendReserve >= windows[i]:
				o.Reason = "lease_or_eligibility"
			default:
				req, err := publishRequest(c)
				if err != nil {
					o.Reason = "invalid_envelope"
					break
				}
				submitCtx, cancel := context.WithDeadline(ctx, start.Add(windows[i]-d.cfg.SendReserve))
				call := time.Now()
				receipt, err := d.publisher.Submit(submitCtx, req)
				// 发布池接纳后仍可能判定 NOT_SENT。接纳 Context 保留到收据或截止时间。
				r.mu.Lock()
				r.stats.SubmitTime += time.Since(call)
				if err == nil {
					r.stats.Submitted++
				}
				r.mu.Unlock()
				if err == nil {
					r.move(submitting, awaiting, 1)
					receipts <- pendingReceipt{item: item, receipt: receipt, cancel: cancel}
					continue
				}
				cancel()
				switch {
				case errors.Is(err, broker.ErrRecovering):
					o.Reason = "broker_recovering"
				case errors.Is(err, broker.ErrPublisherClosed):
					o.Reason = "publisher_closed"
				case errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded):
					o.Reason = "admission_cancelled"
				default:
					o.Reason = "admission_error"
				}
			}
			r.move(submitting, readyToSettle, 1)
			out <- readyObservation{item: item, observation: o}
		}
	}
}

func publishRequest(c Claim) (broker.PublishRequest, error) {
	var e generation.Envelope
	if err := json.Unmarshal(c.Envelope, &e); err != nil {
		return broker.PublishRequest{}, err
	}
	if e.Version != 1 || e.Kind != "EXECUTE" || e.MessageID != c.MessageID || e.AttemptID != c.AttemptID ||
		e.MessageID != fmt.Sprintf("execute-%d", e.AttemptID) || e.UnitID < 1 || e.UnitID != c.UnitID ||
		e.Epoch < 1 || e.Epoch != c.ExecutorEpoch || e.ManifestID < 1 || e.ManifestID != c.ManifestID ||
		(e.ResourceID == 0) != (e.ResourceToken == 0) || e.ResourceID < 0 || e.ResourceToken < 0 ||
		e.Digest == "" || e.Digest != c.ManifestDigest || e.ExecutorID == "" || e.ExecutorID != c.ExecutorID ||
		len(e.ExecutorID) > 63 || e.PlanKey < 0 || e.PlanKey != c.PlanKey {
		return broker.PublishRequest{}, errors.New("Outbox 正式信封无效")
	}
	for i, b := range []byte(e.ExecutorID) {
		if !(b >= 'a' && b <= 'z' || b >= '0' && b <= '9' || i > 0 && b == '-') {
			return broker.PublishRequest{}, errors.New("Outbox 路由无效")
		}
	}
	return broker.PublishRequest{MessageID: c.MessageID, Exchange: broker.Exchange, RoutingKey: e.ExecutorID, Body: c.Envelope}, nil
}

func (d *Dispatcher) collectLoop(ctx context.Context, r *dispatchRun, in <-chan pendingReceipt, out chan<- readyObservation) {
	for pending := range in {
		item := pending.item
		o := Observation{Ownership: item.claim.Ownership, Outcome: ObservedUnknown, Reason: "receipt_unavailable"}
		var latency time.Duration
		select {
		case result, ok := <-pending.receipt:
			if ok && result.MessageID == item.claim.MessageID {
				o.ReturnCode = result.ReturnCode
				latency = result.Latency
				switch result.Status {
				case broker.Routed:
					if result.Confirmed && result.Ack && result.ReturnCode == 0 {
						o.Outcome, o.Reason = ObservedRouted, "confirmed"
					}
				case broker.NotSent:
					o.Outcome, o.Reason = ObservedNotSent, "not_written"
				case broker.Unroutable:
					o.Outcome, o.Reason = ObservedUnroutable, "mandatory_return"
				case broker.Nacked:
					o.Outcome, o.Reason = ObservedNack, "broker_nack"
				case broker.Unknown:
					o.Outcome, o.Reason = ObservedUnknown, "confirmation_uncertain"
				}
			}
		case <-ctx.Done():
			o.Reason = "shutdown_receipt_deadline"
		}
		observability.From(ctx).Event("publisher_confirm", string(o.Outcome), 1)
		pending.cancel()
		r.move(awaiting, readyToSettle, 1)
		out <- readyObservation{item: item, observation: o, latency: latency}
	}
}

func (d *Dispatcher) settleLoop(ctx context.Context, stop context.CancelFunc, r *dispatchRun, in <-chan readyObservation) {
	batch := make([]readyObservation, 0, d.cfg.SettlementBatch)
	var timer *time.Timer
	var tick <-chan time.Time
	flush := func() {
		if len(batch) == 0 {
			return
		}
		if timer != nil {
			timer.Stop()
		}
		tick = nil
		d.settle(ctx, stop, r, batch)
		clear(batch)
		batch = batch[:0]
	}
	for {
		select {
		case result, ok := <-in:
			if !ok {
				flush()
				return
			}
			batch = append(batch, result)
			if len(batch) >= d.cfg.SettlementBatch {
				flush()
			} else if len(batch) == 1 {
				if timer == nil {
					timer = time.NewTimer(d.cfg.SettlementWait)
				} else {
					timer.Reset(d.cfg.SettlementWait)
				}
				tick = timer.C
			}
		case <-tick:
			flush()
		}
	}
}

func (d *Dispatcher) settle(ctx context.Context, stop context.CancelFunc, r *dispatchRun, batch []readyObservation) {
	r.move(readyToSettle, settling, len(batch))
	observations := make([]Observation, len(batch))
	for i, v := range batch {
		observations[i] = v.observation
	}
	start := time.Now()
	results := make([]Verdict, len(batch))
	unresolved := make([]int, len(batch))
	for i := range batch {
		unresolved[i] = i
	}
	if ctx.Err() == nil {
		for attempt := 0; attempt < 2 && len(unresolved) > 0; attempt++ {
			pending := make([]Observation, len(unresolved))
			for i, index := range unresolved {
				pending[i] = observations[index]
			}
			got, stats, err := d.store.SettleBatch(ctx, pending)
			r.mu.Lock()
			addStats(&r.stats.Settlement, stats)
			if err != nil {
				r.stats.SettlementErrors++
			}
			r.mu.Unlock()
			if err == nil && len(got) == len(pending) {
				for i, index := range unresolved {
					results[index] = got[i]
				}
				break
			}
			if errors.Is(err, ErrCommitUnknown) {
				got, err = d.store.ResolveBatch(ctx, pending)
				r.mu.Lock()
				r.stats.Resolves++
				r.stats.Settlement.SQL++
				r.mu.Unlock()
				if err == nil && len(got) == len(pending) {
					retryIndices := unresolved[:0]
					for i, index := range unresolved {
						if got[i].Persisted {
							results[index] = got[i]
						} else {
							retryIndices = append(retryIndices, index)
						}
					}
					unresolved = retryIndices
				}
			}
			if attempt == 0 && len(unresolved) > 0 {
				pause(ctx, 25*time.Millisecond)
			}
		}
	}
	m := observability.From(ctx)
	published, deferred, handoffs := 0, 0, 0
	r.mu.Lock()
	r.stats.SettlementTime += time.Since(start)
	r.stats.SettlementSizes[len(batch)]++
	for i, v := range batch {
		o, res := v.observation, results[i]
		r.stats.Outcomes[o.Outcome]++
		if o.Outcome == ObservedRouted {
			r.stats.Routed++
			observe(r.confirm[:], v.latency)
		}
		decision := res.Decision
		if decision == AlreadySettled {
			decision = res.Original
		}
		switch decision {
		case Updated:
			if o.Outcome == ObservedRouted {
				r.stats.Published++
				published++
				observe(r.completion[:], time.Since(v.item.claimedAt))
			} else {
				r.stats.Deferred++
				deferred++
			}
		case OwnershipLost:
			r.stats.OwnershipLost++
		case StateConflict:
			r.stats.StateConflicts++
		case AlreadyTerminal:
			r.stats.AlreadyTerminal++
		}
		if !res.Persisted {
			r.stats.HandedOff++
			handoffs++
			r.stats.Handoffs = append(r.stats.Handoffs, o)
			slog.Warn("Outbox 回写移交恢复", "message_id", o.MessageID, "owner", o.Owner, "generation", o.Generation, "outcome", o.Outcome, "reason", o.Reason)
			stop()
		}
	}
	r.mu.Unlock()
	m.Event("outbox_settlement", "published", published)
	m.Event("outbox_settlement", "retry_scheduled", deferred)
	m.Event("outbox_settlement", "unresolved", handoffs)
	r.move(settling, released, len(batch))
}

func addStats(dst *ClaimStats, src ClaimStats) {
	dst.SQL += src.SQL
	dst.Transactions += src.Transactions
	dst.Commits += src.Commits
	dst.Retries += src.Retries
	dst.Candidates += src.Candidates
	dst.ScanTime += src.ScanTime
	dst.TxTime += src.TxTime
	dst.CommitTime += src.CommitTime
	dst.AuditTime += src.AuditTime
}

func observe(hist []int, d time.Duration) {
	hist[min(int(d/(250*time.Microsecond)), len(hist)-1)]++
}

func percentiles(hist []int) (out [3]float64) {
	total := 0
	for _, n := range hist {
		total += n
	}
	if total == 0 {
		return
	}
	for j, p := range []int{50, 95, 99} {
		target := (total*p + 99) / 100
		count := 0
		for i, n := range hist {
			count += n
			if count >= target {
				out[j] = float64(i) * .25
				break
			}
		}
	}
	return
}
