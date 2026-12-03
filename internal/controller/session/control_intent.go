package session

import (
	"context"
	"database/sql"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *Service) GetExecutionControl(ctx context.Context, r *pb.ExecutionControlRequest) (*pb.ExecutionControlReply, error) {
	i := r.GetSession()
	if !validIdentity(i.GetExecutorId(), i.GetInstanceId(), i.GetCredential()) ||
		!opaquePattern.MatchString(i.GetVolumeId()) || i.GetSessionEpoch() < 1 ||
		r.GetAfterAttemptId() < 0 || r.GetLimit() > 200 || r.GetThroughAttemptId() < 0 || len(r.GetPriorityAttemptIds()) > 32 {
		return nil, status.Error(codes.InvalidArgument, "invalid control query")
	}
	for _, id := range r.GetPriorityAttemptIds() {
		if id < 1 {
			return nil, status.Error(codes.InvalidArgument, "invalid priority attempt")
		}
	}
	if r.GetBoundedScan() && r.GetAfterAttemptId() == 0 && r.GetThroughAttemptId() == 0 && len(r.GetPriorityAttemptIds()) == 0 {
		empty, err := s.idleControl(ctx, i)
		if err != nil {
			return nil, err
		}
		if empty {
			return &pb.ExecutionControlReply{}, nil
		}
	}
	limit := int(r.GetLimit())
	if limit == 0 {
		limit = 50
	}
	return transact(ctx, s.commandGate, func(ctx context.Context, tx *sql.Tx) (*pb.ExecutionControlReply, error) {
		if err := lockCommandSession(ctx, tx, i); err != nil {
			return nil, err
		}
		if r.GetBoundedScan() {
			return boundedControl(ctx, tx, r, limit)
		}
		// 非锁定读遵守 Job → Node 锁序。Node 共享锁保护查询期间的当前会话。
		rows, err := tx.QueryContext(ctx, `SELECT s.job_id,u.id,a.id,a.executor_session_epoch,o.instance_id,
 COALESCE(g.launch_id,''),s.request_id,s.version,s.reason,s.source,
 DATE_FORMAT(s.accepted_at,'%Y-%m-%dT%H:%i:%s.%fZ')
 FROM execution_attempts a
 JOIN execution_units u ON u.id=a.execution_unit_id JOIN job_stops s ON s.job_id=u.job_id
 JOIN executor_registrations o ON o.executor_id=a.executor_id AND o.session_epoch=a.executor_session_epoch
 LEFT JOIN execution_start_grants g ON g.attempt_id=a.id
 WHERE a.executor_id=? AND a.id>? AND (g.attempt_id IS NOT NULL OR u.current_attempt_id=a.id)
 ORDER BY a.id LIMIT ?`, i.ExecutorId, r.AfterAttemptId, limit+1)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		result := &pb.ExecutionControlReply{}
		for rows.Next() {
			if len(result.Intents) == limit {
				result.NextAfterAttemptId = result.Intents[limit-1].AttemptId
				break
			}
			var v pb.ExecutionStopIntent
			if err = rows.Scan(&v.JobId, &v.ExecutionUnitId, &v.AttemptId, &v.OriginalEpoch, &v.OriginalInstanceId,
				&v.HistoricalLaunchId, &v.StopRequestId, &v.StopVersion, &v.Reason, &v.Source, &v.AcceptedAt); err != nil {
				return nil, err
			}
			result.Intents = append(result.Intents, &v)
		}
		return result, rows.Err()
	}, s.db, s.gate)
}
