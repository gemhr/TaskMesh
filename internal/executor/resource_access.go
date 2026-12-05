package executor

import (
	"context"
	"log/slog"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/platform/journal"
	"github.com/gemhr/TaskMesh/internal/platform/observability"
	"github.com/gemhr/TaskMesh/internal/platform/resourcelease"
)

func (c *CommandControl) resourceRequest(x journal.Receipt, launch string) *pb.ResourceAccessRequest {
	e := x.Envelope
	return &pb.ResourceAccessRequest{Session: c.identity, JobId: e.ManifestID, ExecutionUnitId: e.UnitID, AttemptId: e.AttemptID,
		ResourceId: e.ResourceID, ResourceFencingToken: e.ResourceToken, LaunchId: launch}
}

func (c *CommandControl) renewResource(ctx context.Context, cancelExecution context.CancelCauseFunc, p *pb.ResourceAccessRequest, lease *resourcelease.Lease) {
	defer lease.Close()
	// 同一执行身份的请求由本协程串行发送。
	p.Renew = true
	for ctx.Err() == nil {
		failures := 0
		err := lease.Renew(lease.NormalDelay(), func(call context.Context, retry bool) (int64, error) {
			if retry {
				observability.From(ctx).Event("renewal_rpc", "retry", 1)
			}
			ack, err := c.client.AccessResource(call, p)
			if err != nil {
				failures++
				if failures == 1 && ctx.Err() == nil {
					slog.WarnContext(ctx, "resource_renew_rpc_failed", "executor_id", p.GetSession().GetExecutorId(),
						"epoch", p.GetSession().GetSessionEpoch(), "job_id", p.JobId, "attempt_id", p.AttemptId,
						"resource_id", p.ResourceId, "error_category", observability.RPCOutcome(err))
				}
			}
			return ack.GetLeaseRemainingMs(), err
		})
		if err != nil {
			cancelExecution(err)
			return
		}
		if failures > 0 {
			slog.InfoContext(ctx, "resource_renew_recovered", "attempt_id", p.AttemptId, "resource_id", p.ResourceId, "failed_requests", failures)
		}
	}
}
