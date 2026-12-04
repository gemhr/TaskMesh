package resourcelease

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestRenewalRecoversUnknownResultAndUsesRequestTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(t.Context())
		defer cancel(nil)
		sent := time.Now()
		time.Sleep(200 * time.Millisecond)
		l, err := New(ctx, cancel, sent, 30000)
		if err != nil {
			t.Fatal(err)
		}
		defer l.Close()
		original := sent.Add(30*time.Second - stopReserve)
		if !l.Deadline().Equal(original) {
			t.Fatal(l.Deadline(), original)
		}
		attempts := 0
		err = l.Renew(0, func(_ context.Context, retry bool) (int64, error) {
			attempts++
			if retry != (attempts > 1) || !l.Deadline().Equal(original) {
				t.Fatal(retry, l.Deadline())
			}
			if attempts <= 4 {
				return 900000, status.Error(codes.Unavailable, "commit outcome unknown")
			}
			sent = time.Now()
			time.Sleep(300 * time.Millisecond)
			return 900000, nil
		})
		if err != nil || attempts != 5 || !l.Deadline().Equal(sent.Add(900*time.Second-stopReserve)) {
			t.Fatal(err, attempts, l.Deadline())
		}
	})
}

func TestLeaseDeadlineCancelsWhileRPCBlocked(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(t.Context())
		defer cancel(nil)
		sent := time.Now()
		l, err := New(ctx, cancel, sent, stopReserve.Milliseconds()+300)
		if err != nil {
			t.Fatal(err)
		}
		defer l.Close()
		err = l.Renew(0, func(call context.Context, _ bool) (int64, error) {
			<-ctx.Done() // 忽略单次 RPC Context，模拟长时间不返回。
			if !errors.Is(context.Cause(ctx), ErrBudget) || call.Err() == nil {
				t.Fatal(context.Cause(ctx), call.Err())
			}
			time.Sleep(time.Second)
			return 900000, nil
		})
		if !errors.Is(err, ErrBudget) || !l.Deadline().Equal(sent.Add(300*time.Millisecond)) {
			t.Fatal(err, l.Deadline())
		}
	})
}

func TestRenewalReplacesTimerWithoutRevivingCancelledLease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(t.Context())
		defer cancel(nil)
		l, err := New(ctx, cancel, time.Now(), stopReserve.Milliseconds()+500)
		if err != nil {
			t.Fatal(err)
		}
		defer l.Close()
		time.Sleep(350 * time.Millisecond)
		err = l.Renew(0, func(context.Context, bool) (int64, error) {
			time.Sleep(100 * time.Millisecond)
			return stopReserve.Milliseconds() + 700, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(75 * time.Millisecond)
		synctest.Wait()
		if ctx.Err() != nil {
			t.Fatal("原计时器取消了已成功续期的执行", context.Cause(ctx))
		}
		deadline := l.Deadline()
		time.Sleep(time.Until(deadline))
		synctest.Wait()
		if !errors.Is(context.Cause(ctx), ErrBudget) {
			t.Fatal(context.Cause(ctx))
		}
		err = l.confirm(time.Now(), 900000)
		if !errors.Is(err, ErrBudget) || !l.Deadline().Equal(deadline) {
			t.Fatal(err, l.Deadline())
		}
	})
}

func TestRenewalStopsOnAuthorityFailureAndParentCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(t.Context())
		defer cancel(nil)
		l, err := New(ctx, cancel, time.Now(), 30000)
		if err != nil {
			t.Fatal(err)
		}
		defer l.Close()
		for _, code := range []codes.Code{codes.FailedPrecondition, codes.NotFound, codes.PermissionDenied, codes.Internal} {
			n := 0
			err := l.Renew(0, func(context.Context, bool) (int64, error) {
				n++
				return 0, status.Error(code, "revoked or invalid")
			})
			if n != 1 || status.Code(err) != code {
				t.Fatal(n, err)
			}
		}
		go func() { time.Sleep(time.Millisecond); cancel(context.Canceled) }()
		err = l.Renew(time.Second, func(context.Context, bool) (int64, error) {
			t.Fatal("取消后仍然发起续期")
			return 0, nil
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	})
}
