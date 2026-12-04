package scheduler

import (
	"context"
	"database/sql"
)

// 前驱已结算且旧操作已封闭才能续租。相同在线 epoch 在此取得下一次执行绑定，
// 期间即使过期隔离也需要重新核对已提交的安全决定，历史 Attempt 无续期资格。
func (s *Service) handoffResource(ctx context.Context, tx *sql.Tx, c Candidate) (int64, error) {
	var token int64
	err := tx.QueryRowContext(ctx, `SELECT fencing_token FROM environment_resources
 WHERE id=? AND environment_run_id=? AND executor_id=? AND resource_type='controlled-sql'
 AND health='HEALTHY' AND state IN ('OCCUPIED','QUARANTINED') FOR UPDATE SKIP LOCKED`, c.Resource, c.Environment, c.Executor).Scan(&token)
	if err != nil {
		return 0, err
	}
	var proven bool
	err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM version_gate_decisions d
 JOIN resource_safety_settlements p ON p.attempt_id=d.attempt_id
 JOIN resource_leases l ON l.resource_id=p.resource_id AND l.fencing_token=p.fencing_token
 WHERE d.environment_run_id=? AND d.predecessor_ordinal=? AND d.decision='CONTINUE'
 AND l.environment_run_id=d.environment_run_id AND l.executor_id=? AND l.session_epoch=?
 AND p.resource_id=? AND p.fencing_token=?)
 AND NOT EXISTS(SELECT 1 FROM controlled_resource_operations o JOIN execution_attempts a ON a.id=o.attempt_id
 WHERE a.resource_id=? AND a.resource_fencing_token=? AND o.cleaned_at IS NULL)`,
		c.Environment, c.Ordinal-1, c.Executor, c.Epoch, c.Resource, token, c.Resource, token).Scan(&proven)
	if err != nil {
		return 0, err
	}
	if !proven {
		return 0, ErrNoResource
	}
	if err = one(tx.ExecContext(ctx, `UPDATE environment_resources SET state='OCCUPIED',
 lease_until=TIMESTAMPADD(SECOND,?,UTC_TIMESTAMP(6))
 WHERE id=? AND environment_run_id=? AND fencing_token=?`, resourceLeaseSeconds, c.Resource, c.Environment, token)); err != nil {
		return 0, err
	}
	return token, nil
}
