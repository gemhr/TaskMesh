package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/gemhr/TaskMesh/internal/controller/generation"
	"github.com/gemhr/TaskMesh/internal/platform/broker"
)

type memoryDispatchStore struct {
	mu      sync.Mutex
	pending []Claim
	claim   func()
	settle  func(context.Context, []Observation) ([]Verdict, error)
	resolve func(context.Context, []Observation) ([]Verdict, error)
}

func (s *memoryDispatchStore) ClaimBatch(ctx context.Context, owner string, limit int, lease time.Duration) ([]Claim, ClaimStats, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := min(limit, len(s.pending))
	batch := s.pending[:n:n]
	s.pending = s.pending[n:]
	if s.claim != nil {
		s.claim()
	}
	return batch, ClaimStats{Candidates: n}, ctx.Err()
}

func TestDispatchWaitsForFinalInputScan(t *testing.T) {
	done := make(chan struct{})
	s := &memoryDispatchStore{}
	s.claim = func() {
		s.pending = fixtureClaims(1)
		close(done)
		s.claim = nil
	}
	cfg := configReal("fixture", 1)
	cfg.InputDone = done
	p := fakePublisher(func(_ context.Context, r broker.PublishRequest) (<-chan broker.PublishResult, error) {
		return readyReceipt(routed(r.MessageID)), nil
	})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	stats := runReal(t, ctx, s, p, cfg)
	if stats.Published != 1 || stats.Active != 0 {
		t.Fatal(stats)
	}
}
func (s *memoryDispatchStore) SendWindows(_ context.Context, k []Ownership) ([]time.Duration, error) {
	out := make([]time.Duration, len(k))
	for i := range out {
		out[i] = 30 * time.Second
	}
	return out, nil
}
func (s *memoryDispatchStore) SettleBatch(ctx context.Context, b []Observation) ([]Verdict, ClaimStats, error) {
	if s.settle != nil {
		v, e := s.settle(ctx, b)
		return v, ClaimStats{}, e
	}
	return updatedBatch(b), ClaimStats{}, nil
}
func (s *memoryDispatchStore) ResolveBatch(ctx context.Context, b []Observation) ([]Verdict, error) {
	return s.resolve(ctx, b)
}
func updatedBatch(b []Observation) []Verdict {
	out := make([]Verdict, len(b))
	for i := range out {
		out[i] = Verdict{Decision: Updated, Persisted: true}
	}
	return out
}
func fixtureClaims(n int) []Claim {
	out := make([]Claim, n)
	for i := range out {
		id := int64(i + 1)
		key := fmt.Sprintf("execute-%d", id)
		body, _ := json.Marshal(generation.Envelope{Version: 1, Kind: "EXECUTE", MessageID: key, UnitID: id, AttemptID: id, ExecutorID: "fixture", Epoch: 1, ManifestID: 1, Digest: "digest", PlanKey: i})
		out[i] = Claim{Ownership: Ownership{MessageID: key, Owner: "fixture", Generation: 1}, AttemptID: id,
			UnitID: id, ExecutorID: "fixture", ExecutorEpoch: 1, ManifestID: 1, ManifestDigest: "digest", PlanKey: i, Envelope: body}
	}
	return out
}

func TestDispatchRejectsMismatchedEnvelopeTarget(t *testing.T) {
	claims := fixtureClaims(1)
	var body generation.Envelope
	if err := json.Unmarshal(claims[0].Envelope, &body); err != nil {
		t.Fatal(err)
	}
	body.ExecutorID, body.Epoch = "different-node", 2
	encoded, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	claims[0].Envelope = encoded
	s := &memoryDispatchStore{pending: claims}
	var observed Observation
	s.settle = func(_ context.Context, batch []Observation) ([]Verdict, error) {
		observed = batch[0]
		return updatedBatch(batch), nil
	}
	p := fakePublisher(func(context.Context, broker.PublishRequest) (<-chan broker.PublishResult, error) {
		t.Error("发送了与持久绑定不符的信封")
		return nil, broker.ErrPublisherClosed
	})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	stats := runReal(t, ctx, s, p, configReal("fixture", 1))
	if stats.Submitted != 0 || observed.Outcome != ObservedRejected || observed.Reason != "invalid_envelope" {
		t.Fatal(stats, observed)
	}
}

type fakePublisher func(context.Context, broker.PublishRequest) (<-chan broker.PublishResult, error)

func (f fakePublisher) Submit(ctx context.Context, r broker.PublishRequest) (<-chan broker.PublishResult, error) {
	return f(ctx, r)
}
func (f fakePublisher) Status() broker.PoolStatus {
	return broker.PoolStatus{Slots: []broker.PoolSlotStatus{{Ready: true}}}
}

func routed(id string) broker.PublishResult {
	return broker.PublishResult{MessageID: id, Status: broker.Routed, Confirmed: true, Ack: true}
}
func readyReceipt(result broker.PublishResult) <-chan broker.PublishResult {
	out := make(chan broker.PublishResult, 1)
	out <- result
	close(out)
	return out
}
func TestDispatchClassification(t *testing.T) {
	s := &memoryDispatchStore{pending: fixtureClaims(6)}
	collected := map[string]Observation{}
	s.settle = func(_ context.Context, b []Observation) ([]Verdict, error) {
		for _, o := range b {
			collected[o.MessageID] = o
		}
		return updatedBatch(b), nil
	}
	p := fakePublisher(func(_ context.Context, r broker.PublishRequest) (<-chan broker.PublishResult, error) {
		res := broker.PublishResult{MessageID: r.MessageID}
		switch r.MessageID {
		case "execute-1":
			return nil, broker.ErrRecovering
		case "execute-2":
			res.Status = broker.NotSent
		case "execute-3":
			res = routed(r.MessageID)
		case "execute-4":
			res.Status, res.ReturnCode = broker.Unroutable, 312
		case "execute-5":
			res.Status = broker.Nacked
		case "execute-6":
			res.Status = broker.Unknown
		}
		return readyReceipt(res), nil
	})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	stats := runReal(t, ctx, s, p, configReal("fixture", 6))
	for i, outcome := range []string{ObservedRejected, ObservedNotSent, ObservedRouted, ObservedUnroutable, ObservedNack, ObservedUnknown} {
		id := fmt.Sprintf("execute-%d", i+1)
		if collected[id].Outcome != outcome || stats.Outcomes[outcome] != 1 {
			t.Fatal(collected, stats)
		}
	}
	if stats.Published != 1 || stats.Deferred != 5 || stats.Submitted != 5 || collected["execute-4"].ReturnCode != 312 {
		t.Fatal(stats, collected)
	}
}

func TestDispatchOutOfOrderAndDrain(t *testing.T) {
	s := &memoryDispatchStore{pending: fixtureClaims(2)}
	settled := make(chan string, 2)
	s.settle = func(_ context.Context, b []Observation) ([]Verdict, error) {
		for _, o := range b {
			settled <- o.MessageID
		}
		return updatedBatch(b), nil
	}
	first := make(chan broker.PublishResult, 1)
	p := fakePublisher(func(_ context.Context, r broker.PublishRequest) (<-chan broker.PublishResult, error) {
		if r.MessageID == "execute-1" {
			return first, nil
		}
		return readyReceipt(routed(r.MessageID)), nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	d, err := NewDispatcher(s, p, configReal("fixture", 2))
	requireOK(t, err)
	done := make(chan struct{})
	var stats DispatchStats
	var runErr error
	go func() { defer close(done); stats, runErr = d.Run(ctx) }()
	select {
	case id := <-settled:
		if id != "execute-2" {
			t.Fatal(id)
		}
	case <-time.After(time.Second):
		t.Fatal("慢收据阻塞已完成收据")
	}
	cancel()
	first <- routed("execute-1")
	close(first)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("正常排空超时")
	}
	if !errors.Is(runErr, context.Canceled) || stats.Published != 2 || stats.Active != 0 || stats.HandedOff != 0 {
		t.Fatal(stats, runErr)
	}
}

func TestDispatchCommitUnknownReread(t *testing.T) {
	batch := fixtureClaims(2)
	s := &memoryDispatchStore{pending: batch}
	attempts := 0
	s.settle = func(_ context.Context, b []Observation) ([]Verdict, error) {
		attempts++
		if attempts == 1 {
			if len(b) != 2 {
				t.Errorf("首批大小 %d", len(b))
			}
			return nil, ErrCommitUnknown
		}
		if len(b) != 1 || b[0].MessageID != "execute-2" {
			t.Errorf("不应重复写已持久结果 %+v", b)
		}
		return updatedBatch(b), nil
	}
	s.resolve = func(_ context.Context, b []Observation) ([]Verdict, error) {
		res := make([]Verdict, len(b))
		for i, o := range b {
			if o.MessageID == "execute-1" {
				res[i] = Verdict{Decision: Updated, Persisted: true}
			} else {
				res[i] = Verdict{Decision: NeedsRecovery}
			}
		}
		return res, nil
	}
	p := fakePublisher(func(_ context.Context, r broker.PublishRequest) (<-chan broker.PublishResult, error) {
		return readyReceipt(routed(r.MessageID)), nil
	})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	stats := runReal(t, ctx, s, p, configReal("fixture", 2))
	if attempts != 2 || stats.Published != 2 || stats.Resolves != 1 || stats.SettlementErrors != 1 {
		t.Fatal(stats)
	}
}

func TestDispatchForcedHandoff(t *testing.T) {
	for _, failSettlement := range []bool{false, true} {
		t.Run(fmt.Sprint(failSettlement), func(t *testing.T) {
			s := &memoryDispatchStore{pending: fixtureClaims(1)}
			if failSettlement {
				s.settle = func(context.Context, []Observation) ([]Verdict, error) {
					return nil, errors.New("test database unavailable")
				}
			}
			accepted := make(chan struct{})
			p := fakePublisher(func(_ context.Context, r broker.PublishRequest) (<-chan broker.PublishResult, error) {
				close(accepted)
				if failSettlement {
					return readyReceipt(routed(r.MessageID)), nil
				}
				return make(chan broker.PublishResult), nil
			})
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			cfg := configReal("fixture", 1)
			cfg.ShutdownTimeout = 40 * time.Millisecond
			d, err := NewDispatcher(s, p, cfg)
			requireOK(t, err)
			done := make(chan struct{})
			var stats DispatchStats
			var runErr error
			go func() { defer close(done); stats, runErr = d.Run(ctx) }()
			select {
			case <-accepted:
			case <-time.After(time.Second):
				t.Fatal("发布未接纳")
			}
			cancel()
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("强制退出超时")
			}
			if !errors.Is(runErr, ErrRecoveryHandoff) || stats.HandedOff != 1 || stats.Published != 0 || stats.Active != 0 {
				t.Fatal(stats, runErr)
			}
		})
	}
}

type nearlyExpiredStore struct{ *memoryDispatchStore }

func (s nearlyExpiredStore) SendWindows(_ context.Context, keys []Ownership) ([]time.Duration, error) {
	result := make([]time.Duration, len(keys))
	for i := range result {
		result[i] = time.Millisecond
	}
	return result, nil
}

func TestDispatchLeaseMargin(t *testing.T) {
	store := &memoryDispatchStore{pending: fixtureClaims(1)}
	var observation Observation
	store.settle = func(_ context.Context, b []Observation) ([]Verdict, error) {
		observation = b[0]
		return updatedBatch(b), nil
	}
	p := fakePublisher(func(_ context.Context, _ broker.PublishRequest) (<-chan broker.PublishResult, error) {
		t.Error("租约余量不足仍提交")
		return nil, broker.ErrRecovering
	})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	stats := runReal(t, ctx, nearlyExpiredStore{store}, p, configReal("fixture", 1))
	if stats.Submitted != 0 || stats.Published != 0 || observation.Outcome != ObservedRejected || observation.Reason != "lease_or_eligibility" {
		t.Fatal(stats, observation)
	}
}
