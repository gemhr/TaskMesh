package history

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/gemhr/TaskMesh/internal/platform/observability"
	driver "github.com/go-sql-driver/mysql"
)

const (
	scanSize = 32
	maxRows  = 500
)

type Batch struct {
	Attempt       int64
	Moved         int
	Scanned       int
	Rejected      int
	Pending       int
	OldestSeconds int
	Idle          bool
}

type Archiver struct {
	db *sql.DB
}

func NewArchiver(db *sql.DB) *Archiver {
	return &Archiver{db: db}
}

// Move 将冷表插入、热表删除和游标推进放在同一个事务中。
func (a *Archiver) Move(ctx context.Context, retention time.Duration) (Batch, error) {
	if retention < 24*time.Hour || retention > 3650*24*time.Hour {
		return Batch{}, errors.New("case history retention must be between 1 and 3650 days")
	}
	return a.move(ctx, retention, nil)
}

// MoveBefore 执行显式截点的单轮归档，用于受控时间验证。
func (a *Archiver) MoveBefore(ctx context.Context, cutoff time.Time) (Batch, error) {
	return a.move(ctx, 0, cutoff.UTC())
}

func (a *Archiver) move(ctx context.Context, retention time.Duration, cutoff any) (Batch, error) {
	tx, err := a.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return Batch{}, err
	}
	defer tx.Rollback()
	batch, err := move(ctx, tx, int64(retention/time.Second), cutoff)
	if err != nil {
		return batch, err
	}
	return batch, tx.Commit()
}

func move(ctx context.Context, tx *sql.Tx, retentionSeconds int64, cutoff any) (Batch, error) {
	var after, through int64
	err := tx.QueryRowContext(ctx, `SELECT after_attempt_id,through_attempt_id
 FROM case_history_archive_checkpoint WHERE singleton=1 FOR UPDATE SKIP LOCKED`).Scan(&after, &through)
	if errors.Is(err, sql.ErrNoRows) {
		return Batch{Idle: true}, nil
	}
	if err != nil {
		return Batch{}, err
	}
	if through == 0 {
		if err = tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(attempt_id),0) FROM resource_safety_settlements`).Scan(&through); err != nil {
			return Batch{}, err
		}
	}
	// LIMIT 先约束结算主键窗口，保留尚不合格的记录供下一轮重新检查。
	rows, err := tx.QueryContext(ctx, `SELECT w.attempt_id,COALESCE(u.job_id,0),TIMESTAMPDIFF(SECOND,w.settled_at,UTC_TIMESTAMP(6))
 FROM (SELECT attempt_id,settled_at FROM resource_safety_settlements WHERE attempt_id>? AND attempt_id<=?
 ORDER BY attempt_id LIMIT ?) w
 LEFT JOIN execution_attempts a ON a.id=w.attempt_id
   AND w.settled_at<=COALESCE(?,TIMESTAMPADD(SECOND,-?,UTC_TIMESTAMP(6)))
   AND EXISTS(SELECT 1 FROM case_result_history h WHERE h.attempt_id=w.attempt_id)
 LEFT JOIN execution_units u ON u.id=a.execution_unit_id ORDER BY w.attempt_id`, after, through, scanSize, cutoff, retentionSeconds)
	if err != nil {
		return Batch{}, err
	}
	type candidate struct {
		attempt, job int64
		age          int
	}
	var candidates []candidate
	batch := Batch{}
	for rows.Next() {
		var c candidate
		if err = rows.Scan(&c.attempt, &c.job, &c.age); err != nil {
			rows.Close()
			return Batch{}, err
		}
		candidates = append(candidates, c)
		if c.job != 0 {
			batch.Pending++
			batch.OldestSeconds = max(batch.OldestSeconds, c.age)
		}
	}
	if err = rows.Close(); err != nil {
		return Batch{}, err
	}
	if err = rows.Err(); err != nil {
		return Batch{}, err
	}
	for _, c := range candidates {
		batch.Scanned++
		if c.job != 0 {
			batch.Attempt = c.attempt
			batch.Moved, err = moveAttempt(ctx, tx, c.job, c.attempt)
			if err != nil {
				return batch, err
			}
			if batch.Moved == 0 {
				batch.Rejected++
			}
			// 批次正好达到上限时，保留原游标以继续同一 Attempt。
			if batch.Moved == maxRows {
				break
			}
		}
		after = c.attempt
		if c.job != 0 {
			break
		}
	}
	batch.Idle = len(candidates) == 0
	if batch.Idle {
		after, through = 0, 0
	}
	_, err = tx.ExecContext(ctx, `UPDATE case_history_archive_checkpoint SET after_attempt_id=?,through_attempt_id=? WHERE singleton=1`, after, through)
	return batch, err
}

func moveAttempt(ctx context.Context, tx *sql.Tx, job, attempt int64) (int, error) {
	// 与 T8/调度/结算共用 Job 前置锁。锁住后重新核实权威资格。
	var locked int64
	err := tx.QueryRowContext(ctx, `SELECT id FROM jobs WHERE id=? AND status='COMPLETED' FOR UPDATE SKIP LOCKED`, job).Scan(&locked)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}

	var count int
	var last sql.NullInt32
	err = tx.QueryRowContext(ctx, `SELECT COUNT(*),MAX(copied.case_ordinal)
 FROM (
  SELECT h.case_ordinal FROM case_result_history h
  JOIN execution_attempts a ON a.id=h.attempt_id AND a.status='FINISHED'
  JOIN execution_units u ON u.id=a.execution_unit_id AND u.job_id=? AND u.kind='VERSION'
    AND u.current_attempt_id=a.id AND u.status='COMPLETED'
  JOIN environment_runs e ON e.id=u.environment_run_id AND e.status='COMPLETED'
  JOIN execution_start_grants g ON g.attempt_id=a.id
  JOIN execution_reports t ON t.attempt_id=a.id AND t.report_seq=1 AND t.launch_id=g.launch_id AND t.conclusion='FINISHED'
  JOIN execution_safety_evidence f ON f.attempt_id=a.id AND f.launch_id=g.launch_id AND f.kind='LINUX_GROUP_EXITED' AND f.decision='RESOURCE_PENDING'
  JOIN controlled_resource_operations op ON op.attempt_id=a.id AND op.launch_id=g.launch_id AND op.cleaned_at IS NOT NULL
  JOIN resource_safety_settlements p ON p.attempt_id=a.id AND p.resource_id=a.resource_id AND p.fencing_token=a.resource_fencing_token
  WHERE h.attempt_id=?
    AND NOT EXISTS(SELECT 1 FROM environment_resources r WHERE r.environment_run_id=e.id)
    AND NOT EXISTS(
      SELECT 1 FROM execution_units prev JOIN execution_attempts old ON old.execution_unit_id=prev.id
      JOIN execution_start_grants og ON og.attempt_id=old.id
      LEFT JOIN resource_safety_settlements op ON op.attempt_id=old.id
      LEFT JOIN execution_safety_evidence oe ON oe.attempt_id=old.id
      WHERE prev.environment_run_id=e.id AND old.id<>a.id AND
       (op.attempt_id IS NULL OR COALESCE(oe.decision,'')<>'RESOURCE_PENDING'))
    AND EXISTS(SELECT 1 FROM outbox_events o WHERE o.attempt_id=a.id AND o.command_kind='EXECUTE' AND o.status='PUBLISHED')
  ORDER BY h.case_ordinal LIMIT ?
 ) AS copied`, locked, attempt, maxRows).Scan(&count, &last)
	if err != nil || count == 0 {
		return 0, err
	}
	copied, err := tx.ExecContext(ctx, `INSERT INTO archived_case_result_history(attempt_id,execution_unit_id,case_ordinal,outcome)
 SELECT attempt_id,execution_unit_id,case_ordinal,outcome FROM case_result_history WHERE attempt_id=? AND case_ordinal<=?`, attempt, last.Int32)
	if err = checkCount(copied, err, count); err != nil {
		var duplicate *driver.MySQLError
		if errors.As(err, &duplicate) && duplicate.Number == 1062 {
			var differs bool
			check := tx.QueryRowContext(ctx, `SELECT EXISTS(
 SELECT 1 FROM case_result_history h JOIN archived_case_result_history c
 ON c.attempt_id=h.attempt_id AND c.case_ordinal=h.case_ordinal
 WHERE h.attempt_id=? AND h.case_ordinal<=?
 AND (c.execution_unit_id<>h.execution_unit_id OR BINARY c.outcome<>BINARY h.outcome))`, attempt, last.Int32)
			if check.Scan(&differs) == nil {
				if differs {
					return 0, fmt.Errorf("conflicting cold case identity: %w", err)
				}
				return 0, fmt.Errorf("identical case identity found on both sides: %w", err)
			}
		}
		return 0, fmt.Errorf("copy case history: %w", err)
	}
	deleted, err := tx.ExecContext(ctx, `DELETE h FROM case_result_history h JOIN archived_case_result_history c
 ON c.attempt_id=h.attempt_id AND c.case_ordinal=h.case_ordinal AND c.execution_unit_id=h.execution_unit_id AND BINARY c.outcome=BINARY h.outcome
 WHERE h.attempt_id=? AND h.case_ordinal<=?`, attempt, last.Int32)
	if err = checkCount(deleted, err, count); err != nil {
		return 0, fmt.Errorf("remove copied case history: %w", err)
	}
	return count, nil
}

func checkCount(result sql.Result, err error, expected int) error {
	if err != nil {
		return err
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if changed != int64(expected) {
		return fmt.Errorf("affected %d rows, expected %d", changed, expected)
	}
	return nil
}

func (a *Archiver) Run(ctx context.Context, log *slog.Logger, retention time.Duration) {
	m := observability.From(ctx)
	timer := time.NewTimer(0)
	defer timer.Stop()
	retry := false
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		call, cancel := context.WithTimeout(ctx, 2*time.Second)
		observe := m.Start("case_history_archive")
		leave := m.Active("case_history_archive")
		if retry {
			m.Event("case_history_archive", "retry", 1)
		}
		batch, err := a.Move(call, retention)
		leave()
		cancel()
		retry = err != nil
		m.Event("case_history_candidates", "scanned", batch.Scanned)
		m.Event("case_history_candidates", "deferred", batch.Rejected)
		if err == nil {
			m.Set("case_history_archive_pending_in_window", batch.Pending)
			m.Set("case_history_archive_oldest_window_seconds", batch.OldestSeconds)
		}
		delay := 100 * time.Millisecond
		switch {
		case err != nil:
			observe("error")
			log.Warn("case_history_archive_error", "attempt_id", batch.Attempt, "error", err)
			delay = 5 * time.Second
		case batch.Idle:
			observe("idle")
			delay = 10 * time.Second
		default:
			observe("ok")
			m.Event("case_history_rows", "moved", batch.Moved)
			if batch.Moved != 0 {
				m.Set("case_history_archive_last_success_unix", int(time.Now().Unix()))
				log.Debug("case_history_archived", "attempt_id", batch.Attempt, "rows", batch.Moved)
			}
		}
		timer.Reset(delay)
	}
}
