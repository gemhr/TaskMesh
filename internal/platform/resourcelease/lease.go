// Package resourcelease 管理执行器基于中心确认的本地资源安全窗口。
package resourcelease

import (
	"context"
	"errors"
	"math"
	"math/rand/v2"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	stopReserve = 6 * time.Second
	callTimeout = time.Second
	minCall     = 100 * time.Millisecond
	maxInterval = 30 * time.Second
	firstRetry  = 500 * time.Millisecond
	maxRetry    = 4 * time.Second
)

var ErrBudget = errors.New("资源租约的已确认安全窗口不足")

type Lease struct {
	ctx      context.Context
	cancel   context.CancelCauseFunc
	mu       sync.Mutex
	deadline time.Time
	timer    *time.Timer
	closed   bool
}

func New(ctx context.Context, cancel context.CancelCauseFunc, sent time.Time, remainingMS int64) (*Lease, error) {
	l := &Lease{ctx: ctx, cancel: cancel}
	if err := l.confirm(sent, remainingMS); err != nil {
		return nil, err
	}
	return l, nil
}

func (l *Lease) confirm(sent time.Time, remainingMS int64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.ctx.Err() != nil {
		return context.Cause(l.ctx)
	}
	if l.closed || remainingMS <= 0 || remainingMS > math.MaxInt64/int64(time.Millisecond) {
		return ErrBudget
	}
	// RPC 发起时刻早于中心取样，使用同一进程的单调时钟，扣除停止余量。
	next := sent.Add(time.Duration(remainingMS)*time.Millisecond - stopReserve)
	now := time.Now()
	if (!l.deadline.IsZero() && !now.Before(l.deadline)) || next.Sub(now) < minCall {
		return ErrBudget
	}
	l.deadline = next
	if l.timer == nil {
		l.timer = time.AfterFunc(next.Sub(now), l.expire)
	} else {
		l.timer.Reset(next.Sub(now))
	}
	return nil
}

func (l *Lease) expire() {
	l.mu.Lock()
	defer l.mu.Unlock()
	// Reset 前已排队的回调只能裁决当前截止时间。
	if !l.closed && !time.Now().Before(l.deadline) {
		l.cancel(ErrBudget)
	}
}

func (l *Lease) Close() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.closed = true
	l.timer.Stop()
}

func (l *Lease) Deadline() time.Time {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.deadline
}

func spread(base time.Duration) time.Duration {
	delta := base / 10
	return base - delta + time.Duration(rand.Int64N(int64(2*delta)+1))
}

func (l *Lease) NormalDelay() time.Duration {
	return spread(min(maxInterval, max(0, time.Until(l.Deadline()))/3))
}

func wait(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// Renew 每次调用处理一个逻辑续期。首次调度由调用方提供，退避与单次 RPC 都受同一安全期限约束。
// invoke 只发起一次 RPC。retry 用于区分同一逻辑机会中的重试。
func (l *Lease) Renew(delay time.Duration, invoke func(context.Context, bool) (int64, error)) error {
	backoff := firstRetry
	retry := false
	for {
		deadline := l.Deadline()
		if time.Until(deadline)-delay < minCall {
			return ErrBudget
		}
		if !wait(l.ctx, delay) {
			return context.Cause(l.ctx)
		}
		sent := time.Now()
		if l.ctx.Err() != nil {
			return context.Cause(l.ctx)
		}
		if deadline.Sub(sent) < minCall {
			return ErrBudget
		}
		call, stop := context.WithDeadline(l.ctx, minTime(deadline, sent.Add(callTimeout)))
		remaining, err := invoke(call, retry)
		if err == nil && call.Err() != nil {
			err = status.FromContextError(call.Err()).Err()
		}
		stop()
		if l.ctx.Err() != nil {
			return context.Cause(l.ctx)
		}
		switch status.Code(err) {
		case codes.OK:
			return l.confirm(sent, remaining)
		case codes.ResourceExhausted, codes.Unavailable, codes.DeadlineExceeded:
			delay, retry = spread(min(backoff, maxRetry*10/11)), true
			backoff = min(maxRetry, backoff*2)
		default:
			return err
		}
	}
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}
