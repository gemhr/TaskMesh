package session

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"errors"
	"time"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/gemhr/TaskMesh/internal/platform/observability"
)

const emptyControlQuery = `WITH candidates AS (
 SELECT id,execution_unit_id FROM execution_attempts WHERE executor_id=? ORDER BY id LIMIT ?
 ), bounds AS (
 SELECT COUNT(*) AS total,COALESCE(MAX(id),0) AS last_id FROM candidates
 )
 SELECT n.session_epoch,b.volume_id,b.retired,r.credential_hash,n.lease_until>UTC_TIMESTAMP(6),
 bnd.total,IF(bnd.total=?, (SELECT id FROM execution_attempts WHERE executor_id=n.id ORDER BY id DESC LIMIT 1), bnd.last_id),
 IF(bnd.total=?, (SELECT id FROM candidates ORDER BY id DESC LIMIT 1 OFFSET 1),0),
 EXISTS(SELECT 1 FROM candidates a STRAIGHT_JOIN execution_units u ON u.id=a.execution_unit_id
 STRAIGHT_JOIN job_stops s ON s.job_id=u.job_id)
 FROM executor_nodes n LEFT JOIN executor_bindings b ON b.executor_id=n.id
 LEFT JOIN executor_registrations r ON r.executor_id=n.id AND r.session_epoch=n.session_epoch AND r.instance_id=?
 CROSS JOIN bounds bnd WHERE n.id=?`

// 同一快照核对会话、首屏停止事实与分页边界。首屏覆盖全部历史时也覆盖所有优先项。
func (s *Service) emptyControlPage(ctx context.Context, r *pb.ExecutionControlRequest, limit int) (*pb.ExecutionControlReply, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	release, err := acquireSlots(ctx, s.controlGate, s.gate)
	observability.From(ctx).Event("admission_GetExecutionControl", observability.RPCOutcome(err), 1)
	if err != nil {
		return nil, err
	}
	defer release()
	i := r.Session
	var epoch, through, next int64
	var count int
	var volume sql.NullString
	var retired sql.NullBool
	var credential []byte
	var live, possibleStop bool
	err = s.db.QueryRowContext(ctx, emptyControlQuery, i.ExecutorId, limit+1, limit+1, limit+1, i.InstanceId, i.ExecutorId).
		Scan(&epoch, &volume, &retired, &credential, &live, &count, &through, &next, &possibleStop)
	if errors.Is(err, sql.ErrNoRows) || err == nil && epoch != i.SessionEpoch {
		return nil, status.Error(codes.FailedPrecondition, "session no longer current")
	}
	if err != nil {
		if ctx.Err() != nil {
			return nil, status.FromContextError(ctx.Err()).Err()
		}
		return nil, status.Error(codes.Unavailable, "executor session database unavailable")
	}
	sum := sha256.Sum256(i.Credential)
	if !volume.Valid || !retired.Valid || retired.Bool || volume.String != i.VolumeId || subtle.ConstantTimeCompare(sum[:], credential) != 1 {
		return nil, status.Error(codes.PermissionDenied, "invalid session binding")
	}
	if !live {
		return nil, status.Error(codes.FailedPrecondition, "session expired")
	}
	m := observability.From(ctx)
	if possibleStop || count > limit && len(r.PriorityAttemptIds) > 0 {
		m.Event("execution_control_empty_page", "fallback", 1)
		return nil, nil
	}
	m.Event("execution_control_empty_page", "hit", 1)
	return &pb.ExecutionControlReply{ThroughAttemptId: through, NextAfterAttemptId: next}, nil
}
