package executor

import (
	"context"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/platform/journal"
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
		err := lease.Renew(lease.NormalDelay(), func(call context.Context, _ bool) (int64, error) {
			ack, err := c.client.AccessResource(call, p)
			return ack.GetLeaseRemainingMs(), err
		})
		if err != nil {
			cancelExecution(err)
			return
		}
	}
}
