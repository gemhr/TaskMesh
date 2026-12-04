package jobstop

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"
)

const batchChunk = 64
const unitChunk = 128

// RunSweep 在 Controller 池内轮转 Job，每次事务只推进一个有界区间。
func (s *Service) RunSweep(ctx context.Context, log *slog.Logger) {
	var after int64
	for ctx.Err() == nil {
		sweepCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		job, progressed, err := s.step(sweepCtx, after)
		cancel()
		if err != nil && ctx.Err() == nil {
			log.Warn("job_stop_sweep_retry", "job_id", job, "error", err)
		}
		after = job
		delay := 10 * time.Millisecond
		if !progressed {
			delay = 100 * time.Millisecond
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}

func (s *Service) step(ctx context.Context, after int64) (int64, bool, error) {
	var job int64
	err := s.db.QueryRowContext(ctx, `SELECT job_id FROM job_stops
 WHERE sweep_done=FALSE AND job_id>? ORDER BY job_id LIMIT 1`, after).Scan(&job)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, after > 0, nil
	}
	if err != nil {
		return 0, false, err
	}
	progressed, err := s.sweep(ctx, job)
	return job, progressed, err
}

func (s *Service) sweep(ctx context.Context, job int64) (bool, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return false, fmt.Errorf("begin sweep: %w", err)
	}
	defer tx.Rollback()
	var lockedJob int64
	if err = tx.QueryRowContext(ctx, "SELECT id FROM jobs WHERE id=? FOR UPDATE", job).Scan(&lockedJob); err != nil {
		return false, fmt.Errorf("lock job: %w", err)
	}
	var source string
	var after int64
	var done bool
	if err = tx.QueryRowContext(ctx, "SELECT source,sweep_after,sweep_done FROM job_stops WHERE job_id=?", job).Scan(&source, &after, &done); err != nil || done {
		return false, err
	}
	batchState, unitState := "CANCELLED", "CANCELLED"
	if source == "PLANNER" {
		batchState, unitState = "ABORTED", "SKIPPED"
	}
	result, err := tx.ExecContext(ctx, `UPDATE job_batches SET status=?,owner=NULL,lease_until=NULL
 WHERE job_id=? AND status IN ('PENDING','CLAIMED') ORDER BY batch_no LIMIT ?`, batchState, job, batchChunk)
	if err != nil {
		return false, fmt.Errorf("close pending batches: %w", err)
	}
	n, err := result.RowsAffected()
	if err != nil {
		return false, err
	}
	if n == batchChunk {
		return true, tx.Commit()
	}
	last, done, err := sweepUnits(ctx, tx, job, after, unitState)
	if err != nil {
		return false, err
	}
	if done {
		terminal := "CANCELLED"
		if source == "PLANNER" {
			terminal = "SKIPPED"
		}
		changed, e := tx.ExecContext(ctx, `UPDATE environment_runs SET status=? WHERE job_id=? AND status='PLANNED' ORDER BY id LIMIT 64`, terminal, job)
		if e != nil {
			return false, e
		}
		closed, e := changed.RowsAffected()
		if e != nil {
			return false, e
		}
		if closed == 64 {
			done = false
			n += closed
		}
	}
	if last != after || done {
		if err = one(tx.ExecContext(ctx, "UPDATE job_stops SET sweep_after=?,sweep_done=? WHERE job_id=? AND sweep_done=FALSE", last, done, job)); err != nil {
			return false, err
		}
	}
	return n != 0 || last != after || done, tx.Commit()
}

// 扫描稳定 plan_key。仍有效的发布认领保留其 T6 正向结算窗口。
func sweepUnits(ctx context.Context, tx *sql.Tx, job, after int64, state string) (int64, bool, error) {
	rows, err := tx.QueryContext(ctx, `SELECT u.plan_key,u.id,u.current_attempt_id,
 u.status IN ('PLANNED','DISPATCHED') AND NOT EXISTS (
   SELECT 1 FROM execution_attempts a FORCE INDEX(execution_unit_id) LEFT JOIN execution_start_grants g ON g.attempt_id=a.id
   WHERE a.execution_unit_id=u.id AND (g.attempt_id IS NOT NULL OR
    (a.status<>'REVOKED' AND NOT (a.id <=> u.current_attempt_id AND a.status IN ('ASSIGNED','RECEIVED'))))),
 EXISTS (SELECT 1 FROM outbox_events o FORCE INDEX(attempt_id) WHERE o.attempt_id=u.current_attempt_id
   AND o.status='CLAIMED' AND o.lease_until>UTC_TIMESTAMP(6))
 FROM (SELECT id,kind,status,plan_key,current_attempt_id FROM execution_units FORCE INDEX(job_id)
 WHERE job_id=? AND plan_key>? ORDER BY plan_key LIMIT ?) u ORDER BY u.plan_key`, job, after, unitChunk)
	if err != nil {
		return after, false, fmt.Errorf("scan unit page: %w", err)
	}
	var units, attempts []any
	last, checked := after, 0
	blocked := false
	for rows.Next() {
		var key, unit int64
		var attempt sql.NullInt64
		var eligible, leased bool
		if err = rows.Scan(&key, &unit, &attempt, &eligible, &leased); err != nil {
			rows.Close()
			return after, false, err
		}
		if eligible && leased {
			blocked = true
			break
		}
		last = key
		checked++
		if eligible {
			units = append(units, unit)
			if attempt.Valid {
				attempts = append(attempts, attempt.Int64)
			}
		}
	}
	if err = rows.Err(); err != nil {
		rows.Close()
		return after, false, err
	}
	if err = rows.Close(); err != nil {
		return after, false, err
	}
	if len(units) > 0 {
		if err = disposeUnits(ctx, tx, units, attempts, state); err != nil {
			return after, false, err
		}
	}
	return last, !blocked && checked < unitChunk, nil
}

// Job 排他锁挡住新生成、派发及授权。条件写保留原指针、收件及发布历史。
func disposeUnits(ctx context.Context, tx *sql.Tx, units, attempts []any, state string) error {
	unitKeys := strings.TrimSuffix(strings.Repeat("?,", len(units)), ",")
	res, err := tx.ExecContext(ctx, `UPDATE execution_units FORCE INDEX(PRIMARY) SET status=? WHERE id IN (`+unitKeys+`) AND status IN ('PLANNED','DISPATCHED')`, append([]any{state}, units...)...)
	if err != nil {
		return fmt.Errorf("close units: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != int64(len(units)) {
		return ErrConflict
	}
	if _, err = tx.ExecContext(ctx, `UPDATE case_executions SET state='NOT_RUN',reason='JOB_STOP' WHERE execution_unit_id IN (`+unitKeys+`) AND state='PLANNED'`, units...); err != nil {
		return err
	}
	if len(attempts) == 0 {
		return nil
	}
	attemptKeys := strings.TrimSuffix(strings.Repeat("?,", len(attempts)), ",")
	if _, err = tx.ExecContext(ctx, `UPDATE execution_attempts FORCE INDEX(PRIMARY) SET status='REVOKED'
 WHERE id IN (`+attemptKeys+`) AND status IN ('ASSIGNED','RECEIVED')`, attempts...); err != nil {
		return fmt.Errorf("revoke attempts: %w", err)
	}
	_, err = tx.ExecContext(ctx, `UPDATE outbox_events FORCE INDEX(attempt_id)
 SET status='VOID',owner=NULL,lease_until=NULL
 WHERE attempt_id IN (`+attemptKeys+`) AND (status='PENDING' OR (status='CLAIMED' AND (lease_until IS NULL OR lease_until<=UTC_TIMESTAMP(6))))`, attempts...)
	if err != nil {
		return fmt.Errorf("void outbox: %w", err)
	}
	return nil
}
