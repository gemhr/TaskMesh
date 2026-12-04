package aggregation

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/gemhr/TaskMesh/internal/platform/result"
)

const terminalUnits = "('COMPLETED','FAILED','CANCELLED','SKIPPED')"

func unitTerminal(state string) bool {
	return state == "COMPLETED" || state == "FAILED" || state == "CANCELLED" || state == "SKIPPED"
}

// 调用方已经锁定 Job 和 Unit。历史证据可以清除历史风险，但不改当前指针。
func AdvanceUnit(ctx context.Context, tx *sql.Tx, unit int64, state string, current sql.NullInt64) error {
	if !current.Valid || unitTerminal(state) {
		return nil
	}
	var kind, conclusion, source string
	var historicalExecution, openRisk, stopScoped bool
	if err := tx.QueryRowContext(ctx, `SELECT s.kind,COALESCE(r.conclusion,''),COALESCE(j.source,''),JSON_CONTAINS_PATH(CAST(s.body AS CHAR),'one','$.stop'),
 EXISTS(SELECT 1 FROM execution_attempts a JOIN execution_safety_evidence e ON e.attempt_id=a.id
  WHERE a.execution_unit_id=u.id AND a.id<>u.current_attempt_id AND e.kind='LINUX_GROUP_EXITED'),
 EXISTS(SELECT 1 FROM execution_attempts a
  LEFT JOIN execution_start_grants g ON g.attempt_id=a.id LEFT JOIN execution_safety_evidence e ON e.attempt_id=a.id
  WHERE a.execution_unit_id=u.id AND ((g.attempt_id IS NOT NULL AND COALESCE(e.decision,'')<>'SAFE')
   OR (g.attempt_id IS NULL AND a.status<>'REVOKED')))
 FROM execution_units u JOIN execution_safety_evidence s ON s.attempt_id=u.current_attempt_id AND s.decision='SAFE'
 LEFT JOIN job_stops j ON j.job_id=u.job_id LEFT JOIN execution_reports r ON r.attempt_id=s.attempt_id AND r.report_seq=1
 WHERE u.id=? AND u.kind='INDEPENDENT' AND u.current_attempt_id=?`, unit, current.Int64).
		Scan(&kind, &conclusion, &source, &stopScoped, &historicalExecution, &openRisk); err != nil {
		if err == sql.ErrNoRows {
			return nil
		}
		return err
	}
	if openRisk {
		return nil
	}
	var next string
	switch {
	case kind == result.NeverStarted && !stopScoped && conclusion == "FAILED":
		next = "FAILED"
	case kind == result.NeverStarted && stopScoped && source == "OPERATOR":
		next = "CANCELLED"
	case kind == result.NeverStarted && stopScoped && source == "PLANNER":
		next = "SKIPPED"
		if historicalExecution {
			next = "FAILED"
		}
	case kind == result.LinuxGroupExited && conclusion == "FINISHED":
		next = "COMPLETED"
	case kind == result.LinuxGroupExited && conclusion == "FAILED":
		next = "FAILED"
	case kind == result.LinuxGroupExited && conclusion == "CANCELLED":
		next = "CANCELLED"
	default:
		return nil
	}
	return exactlyOne(tx.ExecContext(ctx, `UPDATE execution_units SET status=? WHERE id=? AND current_attempt_id=? AND status=?`, next, unit, current.Int64, state))
}

func exactlyOne(res sql.Result, err error) error {
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err == nil && n != 1 {
		return fmt.Errorf("lifecycle changed %d rows", n)
	}
	return err
}

// RunLifecycle 轮转活跃 Job。候选页不锁，最终核验和写入共享同一短事务。
func RunLifecycle(ctx context.Context, db *sql.DB, log *slog.Logger) {
	var after int64
	for ctx.Err() == nil {
		call, cancel := context.WithTimeout(ctx, 2*time.Second)
		jobs, err := lifecycleCandidates(call, db, after)
		cancel()
		if err != nil && ctx.Err() == nil {
			log.Warn("lifecycle_scan_failed", "error", err)
		}
		for _, id := range jobs {
			call, cancel = context.WithTimeout(ctx, 2*time.Second)
			err = FinalizeJob(call, db, id)
			cancel()
			if err != nil && ctx.Err() == nil {
				log.Warn("lifecycle_finalize_pending", "job_id", id, "error", err)
			}
			after = id
		}
		if len(jobs) == 0 {
			after = 0
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func lifecycleCandidates(ctx context.Context, db *sql.DB, after int64) ([]int64, error) {
	rows, err := db.QueryContext(ctx, `SELECT id FROM (
 (SELECT id FROM jobs WHERE status='GENERATING' AND generated_at IS NOT NULL AND id>? ORDER BY id LIMIT 16)
 UNION ALL (SELECT id FROM jobs WHERE status='ACTIVE' AND generated_at IS NOT NULL AND id>? ORDER BY id LIMIT 16)
 UNION ALL (SELECT j.id FROM job_stops s JOIN jobs j ON j.id=s.job_id WHERE s.sweep_done AND j.status='CANCELLING' AND j.id>? ORDER BY j.id LIMIT 16)
 UNION ALL (SELECT j.id FROM job_stops s JOIN jobs j ON j.id=s.job_id WHERE s.sweep_done AND j.status='FAILING' AND j.id>? ORDER BY j.id LIMIT 16)
 ) candidates ORDER BY id LIMIT 16`, after, after, after, after)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	jobs := make([]int64, 0, 16)
	for rows.Next() {
		var id int64
		if err = rows.Scan(&id); err != nil {
			return nil, err
		}
		jobs = append(jobs, id)
	}
	return jobs, rows.Err()
}

func FinalizeJob(ctx context.Context, db *sql.DB, id int64) error {
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var state string
	var stopped, generated bool
	if err = tx.QueryRowContext(ctx, "SELECT status,stop_reason IS NOT NULL,generated_at IS NOT NULL FROM jobs WHERE id=? FOR UPDATE", id).
		Scan(&state, &stopped, &generated); err != nil {
		return err
	}
	var source string
	var closed, swept bool
	switch state {
	case "CANCELLING", "FAILING":
		err = tx.QueryRowContext(ctx, "SELECT source,scope_closed,sweep_done FROM job_stops WHERE job_id=?", id).Scan(&source, &closed, &swept)
		if err == sql.ErrNoRows {
			return nil
		}
		if err != nil {
			return err
		}
		if !stopped || !swept || (state == "CANCELLING" && source != "OPERATOR") || (state == "FAILING" && source != "PLANNER") {
			return nil
		}
	case "GENERATING", "ACTIVE":
		if stopped || !generated {
			return nil
		}
	default:
		return nil
	}
	var unfinished bool
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM execution_units WHERE job_id=?
 AND status NOT IN `+terminalUnits+`)`, id).Scan(&unfinished); err != nil || unfinished {
		return err
	}
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM environment_runs e LEFT JOIN environment_resources r ON r.environment_run_id=e.id
 WHERE e.job_id=? AND (e.status NOT IN ('COMPLETED','FAILED','CANCELLED','SKIPPED') OR r.id IS NOT NULL))`, id).Scan(&unfinished); err != nil || unfinished {
		return err
	}
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM execution_units u JOIN case_executions c ON c.execution_unit_id=u.id
 WHERE u.job_id=? AND c.state='PLANNED')`, id).Scan(&unfinished); err != nil || unfinished {
		return err
	}
	var units, failed, planned, batchSize int64
	err = tx.QueryRowContext(ctx, "SELECT item_count,batch_size FROM manifests WHERE job_id=?", id).Scan(&planned, &batchSize)
	if err == sql.ErrNoRows {
		if !closed {
			return nil
		}
	} else if err != nil {
		return err
	} else {
		if planned <= 0 || batchSize <= 0 {
			return nil
		}
		var total, disposed, done, produced, malformed int64
		err = tx.QueryRowContext(ctx, `SELECT COUNT(*),COALESCE(SUM(status IN ('DONE','FAILED','CANCELLED','ABORTED')),0),
 COALESCE(SUM(status='DONE'),0),COALESCE(SUM(IF(status='DONE',range_end-range_start,0)),0),
 COALESCE(SUM(batch_no<0 OR batch_no*?>=? OR (status='DONE' AND (range_start<>batch_no*? OR range_end<>LEAST(?,range_start+?)))),0)
 FROM job_batches WHERE job_id=?`, batchSize, planned, batchSize, planned, batchSize, id).Scan(&total, &disposed, &done, &produced, &malformed)
		if err != nil {
			return err
		}
		if malformed != 0 || total != (planned+batchSize-1)/batchSize || total != disposed || !stopped && total != done {
			return nil
		}
		err = tx.QueryRowContext(ctx, `SELECT COUNT(*),COALESCE(SUM(status IN ('FAILED','CANCELLED')),0) FROM execution_units WHERE job_id=?`, id).Scan(&units, &failed)
		if err != nil || units != produced {
			return err
		}
	}

	// 终态前再次核对原授权全集，旧版本的未证明历史不会被当前终态遮蔽。
	var risk bool
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM execution_units u JOIN execution_attempts a ON a.execution_unit_id=u.id
 LEFT JOIN execution_start_grants g ON g.attempt_id=a.id LEFT JOIN execution_safety_evidence e ON e.attempt_id=a.id
 LEFT JOIN resource_safety_settlements p ON p.attempt_id=a.id
 WHERE u.job_id=? AND ((g.attempt_id IS NOT NULL AND IF(u.kind='VERSION',p.attempt_id IS NULL,COALESCE(e.decision,'')<>'SAFE')) OR (g.attempt_id IS NULL AND a.status<>'REVOKED')))`, id).Scan(&risk); err != nil || risk {
		return err
	}
	drained, err := closeTerminalOutbox(ctx, tx, id)
	if err != nil {
		return err
	}
	if !drained {
		return tx.Commit()
	}
	next := "COMPLETED"
	if source == "OPERATOR" {
		next = "CANCELLED"
	} else if source == "PLANNER" || failed > 0 {
		next = "FAILED"
	}
	if err = exactlyOne(tx.ExecContext(ctx, "UPDATE jobs SET status=? WHERE id=? AND status=?", next, id, state)); err != nil {
		return err
	}
	return tx.Commit()
}

func closeTerminalOutbox(ctx context.Context, tx *sql.Tx, job int64) (bool, error) {
	rows, err := tx.QueryContext(ctx, `SELECT o.message_id,COALESCE(o.status='CLAIMED' AND o.lease_until>UTC_TIMESTAMP(6),0)
 FROM execution_units u JOIN execution_attempts a ON a.execution_unit_id=u.id
 JOIN outbox_events o ON o.attempt_id=a.id WHERE u.job_id=? AND o.status IN ('PENDING','CLAIMED')
 LIMIT 128`, job)
	if err != nil {
		return false, err
	}
	var ids []string
	blocked := false
	for rows.Next() {
		var id string
		var leased bool
		if err = rows.Scan(&id, &leased); err != nil {
			rows.Close()
			return false, err
		}
		if leased {
			blocked = true
		} else {
			ids = append(ids, id)
		}
	}
	if err = rows.Err(); err != nil {
		rows.Close()
		return false, err
	}
	if err = rows.Close(); err != nil {
		return false, err
	}
	if len(ids) == 0 {
		return !blocked, nil
	}
	raw, err := json.Marshal(ids)
	if err != nil {
		return false, err
	}
	_, err = tx.ExecContext(ctx, `UPDATE outbox_events o JOIN JSON_TABLE(?, '$[*]' COLUMNS(
 message_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin PATH '$')) k ON k.message_id=o.message_id
 SET o.status='VOID',o.owner=NULL,o.lease_until=NULL
 WHERE o.status='PENDING' OR (o.status='CLAIMED' AND (o.lease_until IS NULL OR o.lease_until<=UTC_TIMESTAMP(6)))`, string(raw))
	return false, err
}
