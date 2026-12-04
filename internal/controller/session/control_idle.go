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
)

const emptyControlQuery = `WITH candidates AS (
 SELECT id,execution_unit_id FROM execution_attempts WHERE executor_id=? ORDER BY id LIMIT ?
 )
 SELECT n.session_epoch,b.volume_id,b.retired,r.credential_hash,n.lease_until>UTC_TIMESTAMP(6),
 (SELECT COUNT(*) FROM candidates),(SELECT COALESCE(MAX(id),0) FROM candidates),
 EXISTS(SELECT 1 FROM candidates a STRAIGHT_JOIN execution_units u ON u.id=a.execution_unit_id
 STRAIGHT_JOIN job_stops s ON s.job_id=u.job_id)
 FROM executor_nodes n LEFT JOIN executor_bindings b ON b.executor_id=n.id
 LEFT JOIN executor_registrations r ON r.executor_id=n.id AND r.session_epoch=n.session_epoch AND r.instance_id=?
 WHERE n.id=?`

// 单条一致性读检查会话及首屏候选。首屏覆盖全部历史时，本执行器的优先项也在其中。
// 可能存在停止事实或后续页时回到原事务。空页只是只读快照。
func (s *Service) emptyControlPage(ctx context.Context, r *pb.ExecutionControlRequest, limit int) (*pb.ExecutionControlReply, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	release, err := acquireSlots(ctx, s.controlGate, s.gate)
	if err != nil {
		return nil, err
	}
	defer release()
	i := r.Session
	var epoch, through int64
	var count int
	var volume sql.NullString
	var retired sql.NullBool
	var credential []byte
	var live, possibleStop bool
	err = s.db.QueryRowContext(ctx, emptyControlQuery, i.ExecutorId, limit+1, i.InstanceId, i.ExecutorId).
		Scan(&epoch, &volume, &retired, &credential, &live, &count, &through, &possibleStop)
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
	if count > limit || possibleStop {
		return nil, nil
	}
	return &pb.ExecutionControlReply{ThroughAttemptId: through}, nil
}
