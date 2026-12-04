package session

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/controller/aggregation"
	"github.com/gemhr/TaskMesh/internal/platform/result"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *Service) ReportExecution(ctx context.Context, r *pb.ReportExecutionRequest) (*pb.ReportExecutionReceipt, error) {
	i, x := r.GetSession(), r.GetReport()
	if !validIdentity(i.GetExecutorId(), i.GetInstanceId(), i.GetCredential()) || !opaquePattern.MatchString(i.GetVolumeId()) ||
		i.GetSessionEpoch() < 1 || x.GetJobId() < 1 || x.GetExecutionUnitId() < 1 || x.GetAttemptId() < 1 ||
		x.GetOriginalEpoch() < 1 || !opaquePattern.MatchString(x.GetLaunchId()) ||
		!opaquePattern.MatchString(x.GetOriginalInstanceId()) || len(x.GetMessageId()) < 1 || len(x.GetMessageId()) > 64 ||
		len(x.GetCommandSha256()) != sha256.Size || len(r.GetReportSha256()) != sha256.Size ||
		len(x.GetResultBody()) > result.MaxBody || len(x.GetStopReason()) > 255 {
		return nil, status.Error(codes.InvalidArgument, "invalid execution report")
	}
	if x.GetExecutorId() != i.GetExecutorId() || x.GetVolumeId() != i.GetVolumeId() || x.GetOriginalEpoch() > i.GetSessionEpoch() {
		return nil, status.Error(codes.PermissionDenied, "invalid result submitter")
	}
	if x.GetProtocolVersion() != result.Version || x.GetReportSeq() != 1 || x.GetFinalSeq() != 1 {
		return nil, status.Error(codes.FailedPrecondition, "v1 execution requires a single final report")
	}
	digest, err := result.Digest(x)
	if err != nil || !bytes.Equal(digest[:], r.ReportSha256) {
		return nil, status.Error(codes.InvalidArgument, "invalid execution report digest")
	}
	conclusion, err := result.Decode(x)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	return transact(ctx, s.commandGate, func(ctx context.Context, tx *sql.Tx) (*pb.ReportExecutionReceipt, error) {
		return settleReport(ctx, tx, i, x, digest[:], conclusion)
	}, s.db, s.gate)
}

func settleReport(ctx context.Context, tx *sql.Tx, i *pb.SessionIdentity, x *pb.ExecutionReport, digest []byte, conclusion string) (*pb.ReportExecutionReceipt, error) {
	var job int64
	if err := tx.QueryRowContext(ctx, "SELECT id FROM jobs WHERE id=? FOR SHARE", x.JobId).Scan(&job); err != nil {
		return nil, commandMissing(err)
	}
	var kind, unitState string
	var current sql.NullInt64
	if err := tx.QueryRowContext(ctx, `SELECT kind,status,current_attempt_id FROM execution_units
 WHERE id=? AND job_id=? FOR UPDATE`, x.ExecutionUnitId, job).Scan(&kind, &unitState, &current); err != nil {
		return nil, commandMissing(err)
	}
	if kind != "INDEPENDENT" && kind != "VERSION" {
		return nil, status.Error(codes.FailedPrecondition, "resource-backed result is unavailable")
	}
	if err := lockCommandSession(ctx, tx, i); err != nil {
		return nil, markCurrentSession(err)
	}

	var target, attemptState string
	var epoch int64
	if err := tx.QueryRowContext(ctx, `SELECT executor_id,executor_session_epoch,status FROM execution_attempts
 WHERE id=? AND execution_unit_id=? FOR UPDATE`, x.AttemptId, x.ExecutionUnitId).Scan(&target, &epoch, &attemptState); err != nil {
		return nil, commandMissing(err)
	}
	if target != x.ExecutorId || epoch != x.OriginalEpoch {
		return nil, status.Error(codes.PermissionDenied, "original execution session mismatch")
	}

	var launch, volume, instance string
	var commandDigest []byte
	err := tx.QueryRowContext(ctx, `SELECT g.launch_id,r.volume_id,r.body_digest,n.instance_id
 FROM execution_start_grants g
 JOIN execution_receipts r ON r.attempt_id=g.attempt_id
 JOIN outbox_events o ON o.message_id=r.message_id AND o.attempt_id=g.attempt_id
 JOIN executor_registrations n ON n.executor_id=? AND n.session_epoch=?
 WHERE g.attempt_id=? AND r.message_id=? AND o.command_kind='EXECUTE'`, target, epoch, x.AttemptId, x.MessageId).
		Scan(&launch, &volume, &commandDigest, &instance)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, status.Error(codes.FailedPrecondition, "authorized receipt not found")
	}
	if err != nil {
		return nil, err
	}
	if x.VolumeId != volume || x.OriginalInstanceId != instance || !bytes.Equal(x.CommandSha256, commandDigest) {
		return nil, status.Error(codes.PermissionDenied, "result evidence identity mismatch")
	}
	if x.LaunchId != launch {
		return nil, status.Error(codes.PermissionDenied, "launch identity mismatch")
	}

	receipt := &pb.ReportExecutionReceipt{AttemptId: x.AttemptId, ReportSeq: x.ReportSeq, ReportSha256: digest, Conclusion: conclusion}
	var acceptedDigest []byte
	var acceptedConclusion string
	err = tx.QueryRowContext(ctx, `SELECT digest,conclusion FROM execution_reports
 WHERE attempt_id=? AND report_seq=?`, x.AttemptId, x.ReportSeq).Scan(&acceptedDigest, &acceptedConclusion)
	if err == nil {
		if !bytes.Equal(digest, acceptedDigest) {
			return nil, status.Error(codes.AlreadyExists, "report identity already accepted with different content")
		}
		receipt.Conclusion = acceptedConclusion
		receipt.Replayed = true
		return receipt, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	var safetyKind string
	var observed sql.NullInt64
	var stopScoped bool
	err = tx.QueryRowContext(ctx, `SELECT kind,JSON_EXTRACT(CAST(body AS CHAR),'$.observation.observed_us'),JSON_CONTAINS_PATH(CAST(body AS CHAR),'one','$.stop') FROM execution_safety_evidence WHERE attempt_id=?`, x.AttemptId).Scan(&safetyKind, &observed, &stopScoped)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	if (safetyKind == result.NeverStarted && (stopScoped || x.StartedUs != 0 || conclusion != "FAILED" || !result.IsStartFailure(x.ResultBody))) || (safetyKind == result.LinuxGroupExited && (x.StartedUs <= 0 || !observed.Valid || x.StartedUs > observed.Int64)) {
		return nil, status.Error(codes.FailedPrecondition, "result conflicts with safety evidence")
	}
	if attemptState != "AUTHORIZED" && attemptState != "RUNNING" && attemptState != "RECONCILING" {
		return nil, status.Error(codes.FailedPrecondition, "attempt is closed for new results")
	}
	if err = recordCaseResults(ctx, tx, kind, x, conclusion, current.Valid && current.Int64 == x.AttemptId); err != nil {
		return nil, err
	}
	if err = changed(tx.ExecContext(ctx, `INSERT INTO execution_reports
 (attempt_id,report_seq,protocol_version,launch_id,digest,result_digest,result_body,started_us,stop_reason,accepted_epoch,original_epoch,conclusion)
 VALUES (?,?,?,?,?,?,?,?,?,?,?,?)`, x.AttemptId, x.ReportSeq, x.ProtocolVersion, launch, digest, x.ResultSha256, x.ResultBody, x.StartedUs, x.StopReason, i.SessionEpoch, epoch, conclusion)); err != nil {
		return nil, err
	}
	if err = changed(tx.ExecContext(ctx, "UPDATE execution_attempts SET status=? WHERE id=? AND status=?", conclusion, x.AttemptId, attemptState)); err != nil {
		return nil, err
	}
	// 推进已观察启动事实，Unit 安全终态和 Job 聚合等待各自的恢复门禁。
	if current.Valid && current.Int64 == x.AttemptId && unitState == "DISPATCHED" && x.StartedUs > 0 {
		if err = changed(tx.ExecContext(ctx, `UPDATE execution_units SET status='RUNNING'
   WHERE id=? AND current_attempt_id=? AND status='DISPATCHED'`, x.ExecutionUnitId, x.AttemptId)); err != nil {
			return nil, err
		}
		unitState = "RUNNING"
	}
	if err = aggregation.AdvanceUnit(ctx, tx, x.ExecutionUnitId, unitState, current); err != nil {
		return nil, err
	}
	return receipt, nil
}
