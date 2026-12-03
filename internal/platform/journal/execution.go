package journal

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"

	"github.com/gemhr/TaskMesh/internal/platform/result"
)

const schemaV3 = `
CREATE TABLE journal_execution (
 seq INTEGER PRIMARY KEY REFERENCES journal_receipts(seq),
 launch_id TEXT NOT NULL UNIQUE,
 session_instance TEXT NOT NULL,
 intent_us INTEGER NOT NULL,
 timeout_ms INTEGER NOT NULL,
 grant_remaining_ms INTEGER NOT NULL,
 work_dir TEXT NOT NULL,
 pid INTEGER,
 started_us INTEGER,
 ended_us INTEGER,
 outcome TEXT,
 exit_code INTEGER,
 stop_reason TEXT,
 result BLOB,
 reconcile_view TEXT,
 result_digest BLOB
) STRICT;
CREATE INDEX journal_execution_state ON journal_receipts(state,seq);
PRAGMA user_version=3;
`

var ErrExecutionChanged = errors.New("本地启动权已经领取或关闭")

// BeginExecution 原子领取一次启动权。单调授权期限由当前调用者维护。
func (r *Receiver) BeginExecution(ctx context.Context, seq int64, launch, instance, dir string, now, timeout, remaining int64) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return classify(err)
	}
	defer tx.Rollback()
	n, err := tx.ExecContext(ctx, `UPDATE journal_receipts SET state='LAUNCH_INTENT'
 WHERE seq=? AND state='AUTHORIZED' AND `+receiptJobOpen+` AND EXISTS(SELECT 1 FROM journal_control
 WHERE seq=? AND launch_id=? AND blocked_reason IS NULL)`, seq, seq, launch)
	if err = executionChanged(n, err); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO journal_execution(seq,launch_id,session_instance,intent_us,timeout_ms,grant_remaining_ms,work_dir)
 VALUES (?,?,?,?,?,?,?)`, seq, launch, instance, now, timeout, remaining, dir)
	if err != nil {
		return classify(err)
	}
	return classify(tx.Commit())
}

func executionChanged(result interface{ RowsAffected() (int64, error) }, err error) error {
	if err != nil {
		return classify(err)
	}
	n, err := result.RowsAffected()
	if err == nil && n != 1 {
		return ErrExecutionChanged
	}
	return err
}

func (r *Receiver) ExecutionOpen(ctx context.Context, seq int64, launch string) (bool, error) {
	var ok bool
	err := r.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM journal_receipts j JOIN journal_execution x USING(seq)
 WHERE j.seq=? AND x.launch_id=? AND j.state='LAUNCH_INTENT' AND x.stop_reason IS NULL AND NOT EXISTS(SELECT 1 FROM journal_job_stops s WHERE s.job_id=json_extract(CAST(j.body AS TEXT),'$.manifest_id')))`, seq, launch).Scan(&ok)
	return ok, classify(err)
}

func (r *Receiver) CloseExecutionGate(ctx context.Context, seq int64, launch, reason string) error {
	return executionChanged(r.db.ExecContext(ctx, `UPDATE journal_execution SET stop_reason=coalesce(stop_reason,?)
 WHERE seq=? AND launch_id=?`, reason, seq, launch))
}

func (r *Receiver) ExecutionStarted(ctx context.Context, seq int64, launch string, pid int, now int64) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return classify(err)
	}
	defer tx.Rollback()
	if err = executionChanged(tx.ExecContext(ctx, `UPDATE journal_execution SET pid=?,started_us=? WHERE seq=? AND launch_id=? AND pid IS NULL AND start_suppressed=0`, pid, now, seq, launch)); err != nil {
		return err
	}
	if err = executionChanged(tx.ExecContext(ctx, `UPDATE journal_receipts SET state='RUNNING' WHERE seq=? AND state='LAUNCH_INTENT'`, seq)); err != nil {
		return err
	}
	return classify(tx.Commit())
}

type ExecutionResult = result.ExecutionResult

func (r *Receiver) FinishExecution(ctx context.Context, seq int64, launch string, result ExecutionResult) error {
	return r.finishExecution(ctx, seq, launch, result, ProcessObservation{}, false)
}

// FinishObservedExecution 保存上报结果及独立的 Runner 观察证据。
func (r *Receiver) FinishObservedExecution(ctx context.Context, seq int64, launch string, result ExecutionResult, observation ProcessObservation) error {
	return r.finishExecution(ctx, seq, launch, result, observation, false)
}

// FinishBeforeStart 仅由本进程已确定 Start 调用未发生的 Worker 使用。
func (r *Receiver) FinishBeforeStart(ctx context.Context, seq int64, launch string, verdict ExecutionResult) error {
	if verdict.Outcome != "START_FAILED" || !verdict.GroupStopped {
		return ErrStopConflict
	}
	return r.finishExecution(ctx, seq, launch, verdict, ProcessObservation{}, true)
}

func (r *Receiver) finishExecution(ctx context.Context, seq int64, launch string, result ExecutionResult, observation ProcessObservation, beforeStart bool) error {
	body, err := json.Marshal(result)
	if err != nil {
		return err
	}
	sum := sha256.Sum256(body)
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return classify(err)
	}
	defer tx.Rollback()
	if err = executionChanged(tx.ExecContext(ctx, `UPDATE journal_execution SET ended_us=?,outcome=?,exit_code=?,result=?,result_digest=?,
 stop_reason=coalesce(stop_reason,'gate closed') WHERE seq=? AND launch_id=? AND result IS NULL`, result.EndedUS, result.Outcome, result.ExitCode, body, sum[:], seq, launch)); err != nil {
		return err
	}
	state := "REPORT_PENDING"
	if !result.GroupStopped {
		state = "UNCERTAIN"
	}
	if err = executionChanged(tx.ExecContext(ctx, `UPDATE journal_receipts SET state=? WHERE seq=? AND state IN ('LAUNCH_INTENT','RUNNING')`, state, seq)); err != nil {
		return err
	}
	if beforeStart {
		if err = r.recordPreStartFailure(ctx, tx, seq, launch); err != nil {
			return err
		}
	}
	if observation.PID > 0 && observation.RootExited && observation.RootReaped && observation.GroupGone && result.GroupStopped {
		if err = r.recordOSObservation(ctx, tx, seq, launch, observation); err != nil {
			return err
		}
	}
	return classify(tx.Commit())
}

// RecoverExecutions 只在独占 Journal 的新进程中调用，禁止根据旧 PID 操作系统进程。
func (r *Receiver) RecoverExecutions(ctx context.Context) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return classify(err)
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `UPDATE journal_execution SET stop_reason=coalesce(stop_reason,'restart requires reconciliation')
 WHERE start_suppressed=0 AND seq IN (SELECT seq FROM journal_receipts WHERE state IN ('LAUNCH_INTENT','RUNNING'))`); err != nil {
		return classify(err)
	}
	if _, err = tx.ExecContext(ctx, `UPDATE journal_receipts SET state='UNCERTAIN' WHERE state IN ('LAUNCH_INTENT','RUNNING')
 AND EXISTS(SELECT 1 FROM journal_execution x WHERE x.seq=journal_receipts.seq AND x.start_suppressed=0)`); err != nil {
		return classify(err)
	}
	return classify(tx.Commit())
}

func (r *Receiver) HasUncertainExecution(ctx context.Context) (bool, error) {
	var yes bool
	err := r.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM journal_receipts j JOIN journal_execution e USING(seq)
 WHERE j.state='UNCERTAIN')`).Scan(&yes)
	return yes, classify(err)
}

func (r *Receiver) PendingResults(ctx context.Context, after int64, limit int) ([]Receipt, error) {
	return r.scanControl(ctx, `state='REPORT_PENDING' AND seq>?`, limit, after)
}

func (r *Receiver) ExecutionEvidence(ctx context.Context, seq int64) (launch string, body, digest []byte, err error) {
	err = r.db.QueryRowContext(ctx, `SELECT launch_id,result,result_digest FROM journal_execution WHERE seq=?`, seq).Scan(&launch, &body, &digest)
	return launch, body, digest, classify(err)
}

func (r *Receiver) UncertainExecutions(ctx context.Context, after int64, limit int) ([]Receipt, error) {
	return r.scanControl(ctx, `state='UNCERTAIN' AND seq>? AND EXISTS(SELECT 1 FROM journal_execution WHERE seq=journal_receipts.seq)`, limit, after)
}

func (r *Receiver) NoteExecutionReconciled(ctx context.Context, seq int64, launch string) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return classify(err)
	}
	defer tx.Rollback()
	if err = executionChanged(tx.ExecContext(ctx, `UPDATE journal_execution SET reconcile_view='OBSERVE_ONLY'
 WHERE seq=? AND launch_id=? AND EXISTS(SELECT 1 FROM journal_receipts
 WHERE seq=? AND state IN ('REPORT_PENDING','UNCERTAIN','DONE'))`, seq, launch, seq)); err != nil {
		return err
	}
	if err = executionChanged(tx.ExecContext(ctx, `UPDATE journal_control SET historical=1,historical_launch_id=?
 WHERE seq=? AND launch_id=?`, launch, seq, launch)); err != nil {
		return err
	}
	return classify(tx.Commit())
}

func (r *Receiver) ReportEvidence(ctx context.Context, seq int64) (launch, instance, stopReason string, started int64, body, digest []byte, err error) {
	err = r.db.QueryRowContext(ctx, `SELECT e.launch_id,e.session_instance,coalesce(e.stop_reason,''),coalesce(e.started_us,0),e.result,e.result_digest
	FROM journal_execution e JOIN journal_receipts j USING(seq) WHERE e.seq=? AND j.state='REPORT_PENDING'`, seq).
		Scan(&launch, &instance, &stopReason, &started, &body, &digest)
	return launch, instance, stopReason, started, body, digest, classify(err)
}
