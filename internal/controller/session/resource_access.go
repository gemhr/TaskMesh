package session

import (
	"context"
	"database/sql"
	"errors"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// controlled-sql 是由运维目录启用的受控设备。执行器没有设备表写凭据。
const controlledResource = "controlled-sql"

func lockControlledResource(ctx context.Context, tx *sql.Tx, id, env, token int64, executor string) (bool, error) {
	var adapter string
	var eligible bool
	err := tx.QueryRowContext(ctx, `SELECT resource_type,
 COALESCE(environment_run_id=? AND fencing_token=? AND executor_id=? AND health='HEALTHY' AND state='OCCUPIED' AND lease_until>UTC_TIMESTAMP(6),FALSE)
 FROM environment_resources WHERE id=? FOR UPDATE`, env, token, executor, id).Scan(&adapter, &eligible)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return eligible && adapter == controlledResource, err
}

func (s *Service) AccessResource(ctx context.Context, r *pb.ResourceAccessRequest) (*pb.ResourceAccessReceipt, error) {
	i := r.GetSession()
	if !validIdentity(i.GetExecutorId(), i.GetInstanceId(), i.GetCredential()) || !opaquePattern.MatchString(i.GetVolumeId()) ||
		i.GetSessionEpoch() < 1 || r.GetJobId() < 1 || r.GetExecutionUnitId() < 1 || r.GetAttemptId() < 1 || r.GetResourceId() < 1 ||
		r.GetResourceFencingToken() < 1 || !opaquePattern.MatchString(r.GetLaunchId()) {
		return nil, status.Error(codes.InvalidArgument, "invalid resource access identity")
	}
	db, gate := s.db, s.commandGate
	shared := []chan struct{}{s.gate}
	if r.Renew {
		release, err := acquireLeaseSlot(ctx, s.renewalGate, s.renewalWait)
		if err != nil {
			return nil, err
		}
		defer release()
		db, gate, shared = s.leaseDB, s.gate, nil
	}
	return transact(ctx, gate, func(ctx context.Context, tx *sql.Tx) (*pb.ResourceAccessReceipt, error) {
		deny := status.Error(codes.FailedPrecondition, "resource access no longer authorized")
		var live bool
		if err := tx.QueryRowContext(ctx, `SELECT stop_reason IS NULL AND status IN ('ACTIVE','GENERATING') FROM jobs WHERE id=? FOR SHARE`, r.JobId).Scan(&live); err != nil {
			return nil, commandMissing(err)
		}
		if !live {
			return nil, deny
		}
		var env int64
		var ordinal int
		if err := tx.QueryRowContext(ctx, `SELECT environment_run_id,version_ordinal FROM execution_units WHERE id=? AND job_id=? AND kind='VERSION'`, r.ExecutionUnitId, r.JobId).Scan(&env, &ordinal); err != nil {
			return nil, commandMissing(err)
		}
		if err := tx.QueryRowContext(ctx, `SELECT status='ACTIVE' AND current_ordinal=? FROM environment_runs WHERE id=? AND job_id=? FOR SHARE`, ordinal, env, r.JobId).Scan(&live); err != nil {
			return nil, commandMissing(err)
		}
		if !live {
			return nil, deny
		}
		if err := tx.QueryRowContext(ctx, `SELECT COALESCE(current_attempt_id=? AND status IN ('DISPATCHED','RUNNING'),FALSE)
 FROM execution_units WHERE id=? AND environment_run_id=? FOR UPDATE`, r.AttemptId, r.ExecutionUnitId, env).Scan(&live); err != nil {
			return nil, commandMissing(err)
		}
		if !live {
			return nil, deny
		}
		if err := lockCommandSession(ctx, tx, i); err != nil {
			return nil, markCurrentSession(err)
		}
		live, err := lockControlledResource(ctx, tx, r.ResourceId, env, r.ResourceFencingToken, i.ExecutorId)
		if err != nil {
			return nil, err
		}
		if !live {
			return nil, deny
		}
		var state string
		err = tx.QueryRowContext(ctx, `SELECT status FROM execution_attempts WHERE id=? AND execution_unit_id=? AND executor_id=?
 AND executor_session_epoch=? AND resource_id=? AND resource_fencing_token=? FOR UPDATE`, r.AttemptId, r.ExecutionUnitId, i.ExecutorId, i.SessionEpoch, r.ResourceId, r.ResourceFencingToken).Scan(&state)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, deny
		}
		if err != nil {
			return nil, err
		}
		if state != "AUTHORIZED" && state != "RUNNING" {
			return nil, deny
		}
		var initial bool
		err = tx.QueryRowContext(ctx, `SELECT expires_at>UTC_TIMESTAMP(6) FROM execution_start_grants WHERE attempt_id=? AND launch_id=?
 AND NOT EXISTS(SELECT 1 FROM execution_safety_evidence WHERE attempt_id=?)
 AND NOT EXISTS(SELECT 1 FROM resource_safety_settlements WHERE attempt_id=?)`, r.AttemptId, r.LaunchId, r.AttemptId, r.AttemptId).Scan(&initial)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, deny
		}
		if err != nil {
			return nil, err
		}
		var opLive bool
		err = tx.QueryRowContext(ctx, `SELECT cleaned_at IS NULL AND launch_id=? FROM controlled_resource_operations WHERE attempt_id=?`, r.LaunchId, r.AttemptId).Scan(&opLive)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			if r.Renew || !initial {
				return nil, deny
			}
			// 真实受控副作用与资格核验使用同一 Resource 锁和提交。
			if err = changed(tx.ExecContext(ctx, `INSERT INTO controlled_resource_operations(attempt_id,launch_id,started_at)
 SELECT ?,?,UTC_TIMESTAMP(6) FROM executor_nodes n JOIN environment_resources e ON e.id=?
 WHERE n.id=? AND n.session_epoch=? AND n.lease_until>UTC_TIMESTAMP(6) AND e.lease_until>UTC_TIMESTAMP(6)`,
				r.AttemptId, r.LaunchId, r.ResourceId, i.ExecutorId, i.SessionEpoch)); err != nil {
				return nil, err
			}
		case err != nil:
			return nil, err
		case !opLive:
			return nil, deny
		}
		if r.Renew {
			if err = changed(tx.ExecContext(ctx, `UPDATE environment_resources SET lease_until=TIMESTAMPADD(SECOND,?,UTC_TIMESTAMP(6))
 WHERE id=? AND fencing_token=? AND lease_until>UTC_TIMESTAMP(6)`, s.resourceLeaseSeconds, r.ResourceId, r.ResourceFencingToken)); err != nil {
				return nil, err
			}
		}
		var left int64
		if err = tx.QueryRowContext(ctx, `SELECT LEAST(
 TIMESTAMPDIFF(MICROSECOND,UTC_TIMESTAMP(6),r.lease_until),IF(n.lease_until>UTC_TIMESTAMP(6),9223372036854775807,-1)) DIV 1000
 FROM environment_resources r JOIN executor_nodes n ON n.id=r.executor_id WHERE r.id=? AND n.session_epoch=?`, r.ResourceId, i.SessionEpoch).Scan(&left); err != nil {
			return nil, err
		}
		if left < 1 {
			return nil, deny
		}
		return &pb.ResourceAccessReceipt{LeaseRemainingMs: left}, nil
	}, db, shared...)
}
