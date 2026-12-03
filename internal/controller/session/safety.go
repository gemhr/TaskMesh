package session

import (
	"bytes"
	"context"
	"database/sql"
	"errors"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/controller/aggregation"
	"github.com/gemhr/TaskMesh/internal/platform/result"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *Service) ReportStopEvidence(ctx context.Context, r *pb.StopEvidenceRequest) (*pb.StopEvidenceReceipt, error) {
	i := r.GetSession()
	if !validIdentity(i.GetExecutorId(), i.GetInstanceId(), i.GetCredential()) || !opaquePattern.MatchString(i.GetVolumeId()) || i.GetSessionEpoch() < 1 {
		return nil, status.Error(codes.InvalidArgument, "invalid evidence session")
	}
	e, err := result.DecodeSafety(r.GetEvidenceId(), r.GetBody(), r.GetSha256())
	if err != nil || !opaquePattern.MatchString(e.LaunchID) || !opaquePattern.MatchString(e.OriginalInstance) {
		return nil, status.Error(codes.InvalidArgument, "invalid safety evidence")
	}
	if e.ExecutorID != i.ExecutorId || e.VolumeID != i.VolumeId || e.OriginalEpoch > i.SessionEpoch {
		return nil, status.Error(codes.PermissionDenied, "invalid evidence submitter")
	}
	return transact(ctx, s.commandGate, func(ctx context.Context, tx *sql.Tx) (*pb.StopEvidenceReceipt, error) {
		return settleSafety(ctx, tx, i, r, e)
	}, s.db, s.gate)
}

// T10 不提升 Job 共享锁。Unit 锁将当前与历史 Attempt 的 T8/T10 串行化。
func settleSafety(ctx context.Context, tx *sql.Tx, i *pb.SessionIdentity, r *pb.StopEvidenceRequest, e result.SafetyEvidence) (*pb.StopEvidenceReceipt, error) {
	var job int64
	if err := tx.QueryRowContext(ctx, "SELECT id FROM jobs WHERE id=? FOR SHARE", e.JobID).Scan(&job); err != nil {
		return nil, commandMissing(err)
	}
	var kind, unitState string
	var current sql.NullInt64
	if err := tx.QueryRowContext(ctx, `SELECT kind,status,current_attempt_id FROM execution_units
 WHERE id=? AND job_id=? FOR UPDATE`, e.UnitID, job).Scan(&kind, &unitState, &current); err != nil {
		return nil, commandMissing(err)
	}
	if err := lockCommandSession(ctx, tx, i); err != nil {
		return nil, markCurrentSession(err)
	}
	var target, attemptState string
	var epoch int64
	if err := tx.QueryRowContext(ctx, `SELECT executor_id,executor_session_epoch,status FROM execution_attempts
 WHERE id=? AND execution_unit_id=? FOR UPDATE`, e.AttemptID, e.UnitID).Scan(&target, &epoch, &attemptState); err != nil {
		return nil, commandMissing(err)
	}

	var launch, volume, instance string
	err := tx.QueryRowContext(ctx, `SELECT g.launch_id,r.volume_id,reg.instance_id
 FROM execution_start_grants g JOIN execution_receipts r USING(attempt_id)
 JOIN outbox_events o ON o.message_id=r.message_id AND o.attempt_id=g.attempt_id AND o.command_kind='EXECUTE'
 JOIN executor_registrations reg ON reg.executor_id=? AND reg.session_epoch=?
 WHERE g.attempt_id=?`, target, epoch, e.AttemptID).Scan(&launch, &volume, &instance)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, status.Error(codes.FailedPrecondition, "authorized receipt not found")
	}
	if err != nil {
		return nil, err
	}
	if e.ExecutorID != target || e.OriginalEpoch != epoch || e.LaunchID != launch || e.VolumeID != volume || e.OriginalInstance != instance {
		return nil, status.Error(codes.PermissionDenied, "original safety identity mismatch")
	}

	ack := &pb.StopEvidenceReceipt{EvidenceId: r.EvidenceId, AttemptId: e.AttemptID, Sha256: r.Sha256}
	var oldID string
	var oldDigest []byte
	err = tx.QueryRowContext(ctx, `SELECT evidence_id,digest,decision FROM execution_safety_evidence WHERE attempt_id=?`,
		e.AttemptID).Scan(&oldID, &oldDigest, &ack.Decision)
	if err == nil {
		if oldID != r.EvidenceId || !bytes.Equal(oldDigest, r.Sha256) {
			return nil, status.Error(codes.AlreadyExists, "safety evidence conflict")
		}
		ack.Replayed = true
		return ack, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}

	if e.Stop != nil {
		var request, source string
		var version int64
		err = tx.QueryRowContext(ctx, `SELECT request_id,version,source FROM job_stops WHERE job_id=?`, job).Scan(&request, &version, &source)
		if errors.Is(err, sql.ErrNoRows) || err == nil && (request != e.Stop.RequestID || version != e.Stop.Version || source != e.Stop.Source) {
			return nil, status.Error(codes.FailedPrecondition, "safety stop identity mismatch")
		}
		if err != nil {
			return nil, err
		}
	}
	switch attemptState {
	case "AUTHORIZED", "RUNNING", "RECONCILING", "FINISHED", "FAILED", "CANCELLED":
	default:
		return nil, status.Error(codes.FailedPrecondition, "attempt was not authorized")
	}
	var started int64
	var outcome string
	err = tx.QueryRowContext(ctx, `SELECT started_us,JSON_UNQUOTE(JSON_EXTRACT(CAST(result_body AS CHAR),'$.Outcome')) FROM execution_reports WHERE attempt_id=? AND report_seq=1`, e.AttemptID).Scan(&started, &outcome)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	if e.Kind == result.NeverStarted {
		unstarted := attemptState == "AUTHORIZED" || attemptState == "RECONCILING"
		valid := e.Stop != nil && errors.Is(err, sql.ErrNoRows) && unstarted
		if e.Stop == nil {
			valid = (errors.Is(err, sql.ErrNoRows) && unstarted) || (err == nil && started == 0 && outcome == "START_FAILED" && attemptState == "FAILED")
		}
		if !valid {
			return nil, status.Error(codes.FailedPrecondition, "execution already observed")
		}
	} else if err == nil && (started <= 0 || started > e.Observation.ObservedUS) {
		return nil, status.Error(codes.FailedPrecondition, "process evidence conflicts with result")
	}

	ack.Decision = result.Safe
	if kind != "INDEPENDENT" {
		ack.Decision = result.ResourcePending
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO execution_safety_evidence
 (attempt_id,evidence_id,launch_id,volume_id,original_epoch,original_instance,accepted_epoch,version,kind,decision,body,digest,accepted_at,decided_at)
 VALUES(?,?,?,?,?,?,?,?,?,?,?,?,UTC_TIMESTAMP(6),IF(?='SAFE',UTC_TIMESTAMP(6),NULL))`,
		e.AttemptID, r.EvidenceId, launch, volume, epoch, instance, i.SessionEpoch, e.Version, e.Kind, ack.Decision, r.Body, r.Sha256, ack.Decision); err != nil {
		return nil, err
	}
	if ack.Decision == result.Safe {
		if e.Kind == result.NeverStarted && e.Stop != nil {
			if err = changed(tx.ExecContext(ctx, `UPDATE execution_attempts SET status='CANCELLED' WHERE id=? AND status IN ('AUTHORIZED','RECONCILING')`, e.AttemptID)); err != nil {
				return nil, err
			}
		}
		if err = aggregation.AdvanceUnit(ctx, tx, e.UnitID, unitState, current); err != nil {
			return nil, err
		}
	}
	return ack, nil
}

func markCurrentSession(err error) error {
	if st, ok := status.FromError(err); ok && (st.Code() == codes.FailedPrecondition || st.Code() == codes.PermissionDenied) {
		if marked, e := st.WithDetails(&errdetails.ErrorInfo{Domain: result.ErrorDomain, Reason: result.CurrentSessionInvalid}); e == nil {
			return marked.Err()
		}
	}
	return err
}
