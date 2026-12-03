package executor

import (
	"bytes"
	"context"
	"errors"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/platform/journal"
	"github.com/gemhr/TaskMesh/internal/platform/result"
)

var errInvalidReport = errors.New("本地结果证据无效")
var errInvalidReportReceipt = errors.New("中心结果回执与本地事实不符")

func (c *CommandControl) resultRequest(ctx context.Context, x journal.Receipt) (*pb.ReportExecutionRequest, string, error) {
	if x.State != "REPORT_PENDING" {
		return nil, "", errInvalidReport
	}
	launch, instance, stopReason, started, body, sum, err := c.journal.ReportEvidence(ctx, x.Seq)
	if err != nil {
		return nil, "", err
	}
	env := x.Envelope
	report := &pb.ExecutionReport{ProtocolVersion: result.Version, JobId: env.ManifestID, ExecutionUnitId: env.UnitID, AttemptId: env.AttemptID,
		ReportSeq: 1, FinalSeq: 1, MessageId: env.MessageID, ExecutorId: env.ExecutorID, VolumeId: c.journal.VolumeID(), OriginalEpoch: env.Epoch,
		LaunchId: launch, OriginalInstanceId: instance, CommandSha256: x.Digest, ResultBody: body, ResultSha256: sum, StartedUs: started, StopReason: stopReason}
	conclusion, err := result.Decode(report)
	if err != nil {
		return nil, "", errors.Join(errInvalidReport, err)
	}
	digest, err := result.Digest(report)
	if err != nil {
		return nil, "", errors.Join(errInvalidReport, err)
	}
	return &pb.ReportExecutionRequest{Session: c.identity, Report: report, ReportSha256: digest[:]}, conclusion, nil
}

func (c *CommandControl) sendResult(ctx context.Context, r *pb.ReportExecutionRequest, conclusion string) (*pb.ReportExecutionReceipt, error) {
	if err := c.authority.Err(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	stop := context.AfterFunc(c.authority, cancel)
	defer stop()
	receipt, err := c.client.ReportExecution(ctx, r)
	if err != nil {
		return nil, err
	}
	if receipt.GetAttemptId() != r.Report.AttemptId || receipt.GetReportSeq() != r.Report.ReportSeq ||
		!bytes.Equal(receipt.GetReportSha256(), r.ReportSha256) || receipt.GetConclusion() != conclusion {
		return nil, errInvalidReportReceipt
	}
	return receipt, nil
}

// ReportResult submits one durable fact without changing the Journal.
func (c *CommandControl) ReportResult(ctx context.Context, x journal.Receipt) (*pb.ReportExecutionReceipt, error) {
	r, conclusion, err := c.resultRequest(ctx, x)
	if err != nil {
		return nil, err
	}
	return c.sendResult(ctx, r, conclusion)
}
