package session

import (
	"context"
	"database/sql"
)

func versionBusinessFailure(ctx context.Context, tx *sql.Tx, job int64, planKey int, attempt, unit int64) (bool, error) {
	var stop bool
	err := tx.QueryRowContext(ctx, `SELECT COALESCE(JSON_EXTRACT(m.snapshot,CONCAT('$.environments[',?,'].stop_on_case_failure'))=CAST('true' AS JSON),0)
 AND (JSON_UNQUOTE(JSON_EXTRACT(CAST(r.result_body AS CHAR),'$.Outcome'))='EXIT_FAILED'
 OR EXISTS(SELECT 1 FROM case_executions WHERE execution_unit_id=? AND outcome='FAIL'))
 FROM manifests m JOIN execution_reports r ON r.attempt_id=? AND r.report_seq=1 WHERE m.job_id=?`, planKey, unit, attempt, job).Scan(&stop)
	return stop, err
}

func recordVersionStop(ctx context.Context, tx *sql.Tx, env int64, ordinal int, attempt int64, reason string) error {
	if _, err := tx.ExecContext(ctx, `INSERT INTO version_gate_decisions(environment_run_id,predecessor_ordinal,attempt_id,decision,reason,decided_at)
 VALUES(?,?,?,'STOP',?,UTC_TIMESTAMP(6)) ON DUPLICATE KEY UPDATE reason=version_gate_decisions.reason`, env, ordinal, attempt, reason); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE execution_units SET status='SKIPPED' WHERE environment_run_id=? AND version_ordinal>?
 AND status='PLANNED' AND current_attempt_id IS NULL`, env, ordinal); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `UPDATE execution_units u JOIN case_executions c ON c.execution_unit_id=u.id
 SET c.state='NOT_RUN',c.reason=? WHERE u.environment_run_id=? AND u.version_ordinal>? AND u.status='SKIPPED'
 AND u.current_attempt_id IS NULL AND c.state='PLANNED'`, reason, env, ordinal)
	return err
}
