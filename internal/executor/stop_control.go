package executor

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/platform/journal"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const stopPageSize = 100
const stopPagesPerBurst = 4
const stopPollPeriod = 2 * time.Second

type activeExecution struct {
	job    int64
	cancel context.CancelCauseFunc
}

func (c *CommandControl) jobGate(job int64) *sync.Mutex {
	return &c.startGates[uint64(job)%uint64(len(c.startGates))]
}

func (c *CommandControl) applyStop(ctx context.Context, v *pb.ExecutionStopIntent) error {
	if v == nil || v.OriginalEpoch > c.identity.SessionEpoch {
		return journal.ErrStopConflict
	}
	gate := c.jobGate(v.JobId)
	gate.Lock()
	defer gate.Unlock()
	err := c.journal.ApplyStop(ctx, journal.StopIntent{
		JobID: v.JobId, UnitID: v.ExecutionUnitId, AttemptID: v.AttemptId, Epoch: v.OriginalEpoch,
		Version: v.StopVersion, Instance: v.OriginalInstanceId, Launch: v.HistoricalLaunchId, Request: v.StopRequestId,
		Source: v.Source, Reason: v.Reason, AcceptedAt: v.AcceptedAt,
	}, time.Now().UnixMicro())
	if err != nil {
		return err
	}
	// 只通知当前进程拥有的有限执行槽。历史 PID 不进入此路径。
	c.activeExecution.Range(func(_, value any) bool {
		active := value.(activeExecution)
		if active.job == v.JobId {
			active.cancel(journal.ErrJobStopped)
		}
		return true
	})
	return nil
}

func (c *CommandControl) stopPage(ctx context.Context, after, through int64) (*pb.ExecutionControlReply, error) {
	var priority []int64
	c.activeExecution.Range(func(key, _ any) bool {
		priority = append(priority, key.(int64))
		return len(priority) < 32
	})
	call, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	return c.client.GetExecutionControl(call, &pb.ExecutionControlRequest{
		Session: c.identity, BoundedScan: true, AfterAttemptId: after, ThroughAttemptId: through,
		Limit: stopPageSize, PriorityAttemptIds: priority,
	})
}

func (c *CommandControl) persistStopPage(ctx context.Context, page *pb.ExecutionControlReply) error {
	for _, group := range [][]*pb.ExecutionStopIntent{page.PriorityIntents, page.Intents} {
		for _, v := range group {
			if err := c.applyStop(ctx, v); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c *CommandControl) pullStops(ctx context.Context, log *slog.Logger, revoke context.CancelFunc) {
	var after, through int64
	backoff := 500 * time.Millisecond
	for ctx.Err() == nil {
		delay := stopPollPeriod
		for range stopPagesPerBurst {
			page, err := c.stopPage(ctx, after, through)
			if err == nil {
				if page != nil && through > 0 && page.ThroughAttemptId == 0 {
					// 连接换代可能短时回到 WP1。下一轮从头沿用旧命中分页。
					after, through = 0, 0
					break
				}
				if page == nil || (through > 0 && page.ThroughAttemptId != through) ||
					(page.NextAfterAttemptId != 0 && (page.NextAfterAttemptId <= after || (page.ThroughAttemptId > 0 && page.NextAfterAttemptId > page.ThroughAttemptId))) {
					err = errors.New("控制拉取游标无效")
				} else {
					err = c.persistStopPage(ctx, page)
				}
			}
			if err != nil {
				switch status.Code(err) {
				case codes.FailedPrecondition, codes.PermissionDenied, codes.Unauthenticated:
					revoke()
					return
				}
				if ctx.Err() == nil {
					log.Warn("execution_stop_pull_retry", "error", err)
				}
				// 已提交的停止事实保留。保留有界本轮高水位和失败页，下次重试。
				delay = backoff
				backoff = min(5*time.Second, backoff*2)
				break
			}
			backoff = 500 * time.Millisecond
			after, through = page.NextAfterAttemptId, page.ThroughAttemptId
			if after == 0 {
				through = 0
				break
			}
			delay = 250 * time.Millisecond
		}
		if !waitSession(ctx, delay) {
			return
		}
	}
}
