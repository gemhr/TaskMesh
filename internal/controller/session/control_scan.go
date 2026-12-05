package session

import (
	"context"
	"database/sql"
	"encoding/json"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
)

const controlIntentColumns = `
 SELECT s.job_id,u.id,a.id,a.executor_session_epoch,o.instance_id,
 COALESCE(g.launch_id,''),s.request_id,s.version,s.reason,s.source,
 DATE_FORMAT(s.accepted_at,'%Y-%m-%dT%H:%i:%s.%fZ')
`

const controlIntentJoins = `
 FROM targets a JOIN execution_units u ON u.id=a.execution_unit_id
 JOIN job_stops s ON s.job_id=u.job_id
 JOIN executor_registrations o ON o.executor_id=a.executor_id AND o.session_epoch=a.executor_session_epoch
 LEFT JOIN execution_start_grants g ON g.attempt_id=a.id
 WHERE g.attempt_id IS NOT NULL OR u.current_attempt_id=a.id`

const controlIntentProjection = controlIntentColumns + controlIntentJoins + ` ORDER BY a.id`

const boundedControlPageSQL = `SELECT COALESCE(s.job_id,0),u.id,a.id,a.executor_session_epoch,
 COALESCE(o.instance_id,''),COALESCE(g.launch_id,''),COALESCE(s.request_id,''),COALESCE(s.version,0),
 COALESCE(s.reason,''),COALESCE(s.source,''),COALESCE(DATE_FORMAT(s.accepted_at,'%Y-%m-%dT%H:%i:%s.%fZ'),''),
 s.job_id IS NOT NULL AND o.executor_id IS NOT NULL AND (g.attempt_id IS NOT NULL OR COALESCE(u.current_attempt_id=a.id,FALSE))
 FROM (SELECT id,execution_unit_id,executor_id,executor_session_epoch FROM execution_attempts
       WHERE executor_id=? AND id>? AND id<=? ORDER BY id LIMIT ?) a
 JOIN execution_units u ON u.id=a.execution_unit_id
 LEFT JOIN job_stops s ON s.job_id=u.job_id
 LEFT JOIN executor_registrations o ON s.job_id IS NOT NULL AND o.executor_id=a.executor_id AND o.session_epoch=a.executor_session_epoch
 LEFT JOIN execution_start_grants g ON s.job_id IS NOT NULL AND g.attempt_id=a.id
 ORDER BY a.id`

// 固定高水位并按候选（而非命中）分页，稀疏历史也只在同一 RPC 内遍历一页。
func boundedControl(ctx context.Context, tx *sql.Tx, r *pb.ExecutionControlRequest, limit int) (*pb.ExecutionControlReply, error) {
	id := r.Session.ExecutorId
	out := &pb.ExecutionControlReply{ThroughAttemptId: r.ThroughAttemptId}
	var err error
	if out.ThroughAttemptId == 0 {
		err = tx.QueryRowContext(ctx, `SELECT COALESCE((SELECT id FROM execution_attempts WHERE executor_id=? ORDER BY id DESC LIMIT 1),0)`, id).Scan(&out.ThroughAttemptId)
		if err != nil {
			return nil, err
		}
	}
	if len(r.PriorityAttemptIds) > 0 {
		keys, err := json.Marshal(r.PriorityAttemptIds)
		if err != nil {
			return nil, err
		}
		out.PriorityIntents, err = readControlIntents(ctx, tx, `WITH targets AS (
 SELECT a.id,a.execution_unit_id,a.executor_id,a.executor_session_epoch
 FROM JSON_TABLE(?, '$[*]' COLUMNS(id BIGINT PATH '$')) k JOIN execution_attempts a ON a.id=k.id
 WHERE a.executor_id=?)`+controlIntentColumns+controlIntentJoins+` ORDER BY a.id`, string(keys), id)
		if err != nil {
			return nil, err
		}
	}
	if out.ThroughAttemptId <= r.AfterAttemptId {
		return out, nil
	}
	// 同一主键窗口返回候选和命中。额外一条候选只决定是否继续分页。
	rows, err := tx.QueryContext(ctx, boundedControlPageSQL, id, r.AfterAttemptId, out.ThroughAttemptId, limit+1)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var last int64
	for n := 0; rows.Next(); n++ {
		if n == limit {
			out.NextAfterAttemptId = last
			break
		}
		var v pb.ExecutionStopIntent
		var hit bool
		fields := append(controlIntentFields(&v), &hit)
		if err = rows.Scan(fields...); err != nil {
			return nil, err
		}
		last = v.AttemptId
		if hit {
			out.Intents = append(out.Intents, &v)
		}
	}
	return out, rows.Err()
}

func readControlIntents(ctx context.Context, tx *sql.Tx, query string, args ...any) ([]*pb.ExecutionStopIntent, error) {
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*pb.ExecutionStopIntent
	for rows.Next() {
		var v pb.ExecutionStopIntent
		if err = rows.Scan(controlIntentFields(&v)...); err != nil {
			return nil, err
		}
		out = append(out, &v)
	}
	return out, rows.Err()
}

func controlIntentFields(v *pb.ExecutionStopIntent) []any {
	return []any{&v.JobId, &v.ExecutionUnitId, &v.AttemptId, &v.OriginalEpoch, &v.OriginalInstanceId,
		&v.HistoricalLaunchId, &v.StopRequestId, &v.StopVersion, &v.Reason, &v.Source, &v.AcceptedAt}
}
