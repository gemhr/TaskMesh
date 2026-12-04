package executor

import (
	"context"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/platform/journal"
)

func (c *CommandControl) resourceRequest(x journal.Receipt, launch string) *pb.ResourceAccessRequest {
	e := x.Envelope
	return &pb.ResourceAccessRequest{Session: c.identity, JobId: e.ManifestID, ExecutionUnitId: e.UnitID, AttemptId: e.AttemptID,
		ResourceId: e.ResourceID, ResourceFencingToken: e.ResourceToken, LaunchId: launch}
}

func (c *CommandControl) renewResource(ctx context.Context, cancelExecution context.CancelCauseFunc, p *pb.ResourceAccessRequest, remaining int64) {
	// 请求字段由本协程独占。最长间隔不依赖本机时间与数据库时间一致。
	p.Renew = true
	for waitSession(ctx, min(30*time.Second, time.Duration(remaining)*time.Millisecond/3)) {
		ack, err := controlCall(ctx, func(call context.Context) (*pb.ResourceAccessReceipt, error) { return c.client.AccessResource(call, p) })
		if err != nil {
			cancelExecution(err)
			return
		}
		remaining = ack.LeaseRemainingMs
	}
}
