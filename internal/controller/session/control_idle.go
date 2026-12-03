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

// 单条当前读仅能回答无历史、无优先目标的空页。任何可用控制事实仍走锁定事务。
func (s *Service) idleControl(ctx context.Context, i *pb.SessionIdentity) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	release, err := acquireSlots(ctx, s.commandGate, s.gate)
	if err != nil {
		return false, err
	}
	defer release()
	var epoch int64
	var volume sql.NullString
	var retired sql.NullBool
	var credential []byte
	var live, history bool
	err = s.db.QueryRowContext(ctx, `SELECT n.session_epoch,b.volume_id,b.retired,r.credential_hash,n.lease_until>UTC_TIMESTAMP(6),
 EXISTS(SELECT 1 FROM execution_attempts a WHERE a.executor_id=n.id)
 FROM executor_nodes n LEFT JOIN executor_bindings b ON b.executor_id=n.id
 LEFT JOIN executor_registrations r ON r.executor_id=n.id AND r.session_epoch=n.session_epoch AND r.instance_id=?
 WHERE n.id=?`, i.InstanceId, i.ExecutorId).Scan(&epoch, &volume, &retired, &credential, &live, &history)
	if errors.Is(err, sql.ErrNoRows) || err == nil && epoch != i.SessionEpoch {
		return false, status.Error(codes.FailedPrecondition, "session no longer current")
	}
	if err != nil {
		if ctx.Err() != nil {
			return false, status.FromContextError(ctx.Err()).Err()
		}
		return false, status.Error(codes.Unavailable, "executor session database unavailable")
	}
	sum := sha256.Sum256(i.Credential)
	if !volume.Valid || !retired.Valid || retired.Bool || volume.String != i.VolumeId || subtle.ConstantTimeCompare(sum[:], credential) != 1 {
		return false, status.Error(codes.PermissionDenied, "invalid session binding")
	}
	if !live {
		return false, status.Error(codes.FailedPrecondition, "session expired")
	}
	return !history, nil
}
