package session

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"time"

	"github.com/gemhr/TaskMesh/internal/platform/observability"
	"github.com/gemhr/TaskMesh/internal/platform/result"
)

type resourceProof struct {
	Version                                                    int `json:"version"`
	Resource, Token, Environment, Unit, Attempt, OriginalEpoch int64
	Launch, LinuxEvidence, Disposition                         string
}

// RunResourceSettlement 只扫描当前占用，按主键轮转。受控设备的停止和证据与资源事务同提交。
func (s *Service) RunResourceSettlement(ctx context.Context, log *slog.Logger) {
	var after int64
	for ctx.Err() == nil {
		call, cancel := context.WithTimeout(ctx, 650*time.Millisecond)
		rows, err := s.db.QueryContext(call, `SELECT r.id,e.job_id,e.id FROM environment_resources r
 JOIN environment_runs e ON e.id=r.environment_run_id
 JOIN execution_units u ON u.environment_run_id=e.id AND u.version_ordinal=IF(e.status='HANDOFF',e.current_ordinal-1,e.current_ordinal)
 JOIN jobs j ON j.id=e.job_id
 LEFT JOIN execution_reports t ON t.attempt_id=u.current_attempt_id AND t.report_seq=1
 LEFT JOIN execution_safety_evidence l ON l.attempt_id=u.current_attempt_id
 WHERE r.id>? AND r.resource_type='controlled-sql' AND (j.stop_reason IS NOT NULL OR (e.status='ACTIVE' AND (t.attempt_id IS NOT NULL OR l.attempt_id IS NOT NULL)))
 ORDER BY r.id LIMIT 16`, after)
		var page [][3]int64
		if err == nil {
			for rows.Next() {
				var x [3]int64
				if err = rows.Scan(&x[0], &x[1], &x[2]); err != nil {
					break
				}
				page = append(page, x)
			}
			if err == nil {
				err = rows.Err()
			}
			_ = rows.Close()
		}
		cancel()
		if err != nil && ctx.Err() == nil {
			log.Warn("resource_settlement_scan", "error", err)
		}
		for _, x := range page {
			call, cancel := context.WithTimeout(ctx, 650*time.Millisecond)
			measure := observability.From(ctx).Start("safety_recovery_check")
			err = s.settleControlledResource(call, x[1], x[2], x[0])
			if err == nil {
				measure("ok")
			} else {
				measure("error")
			}
			cancel()
			if err != nil && ctx.Err() == nil {
				log.Warn("resource_settlement_retry", "resource_id", x[0], "error", err)
			}
			after = x[0]
		}
		if len(page) == 0 {
			after = 0
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func (s *Service) settleControlledResource(ctx context.Context, job, env, id int64) error {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var stopped bool
	var source string
	if err = tx.QueryRowContext(ctx, `SELECT j.stop_reason IS NOT NULL,COALESCE(p.source,'')
 FROM jobs j LEFT JOIN job_stops p ON p.job_id=j.id WHERE j.id=? FOR SHARE OF j`, job).Scan(&stopped, &source); err != nil {
		return err
	}
	var ordinal, count, planKey int
	var envState string
	if err = tx.QueryRowContext(ctx, `SELECT current_ordinal,version_count,environment_plan_key,status FROM environment_runs WHERE id=? AND job_id=? FOR UPDATE`, env, job).Scan(&ordinal, &count, &planKey, &envState); err != nil {
		return err
	}
	if envState == "HANDOFF" {
		if !stopped {
			return nil
		}
		ordinal--
	}
	var unit int64
	var attempt sql.NullInt64
	var unitState string
	err = tx.QueryRowContext(ctx, `SELECT id,current_attempt_id,status FROM execution_units WHERE environment_run_id=? AND version_ordinal=? FOR UPDATE`, env, ordinal).Scan(&unit, &attempt, &unitState)
	if errors.Is(err, sql.ErrNoRows) || err == nil && !attempt.Valid {
		return nil
	}
	if err != nil {
		return err
	}
	var token int64
	var healthy bool
	err = tx.QueryRowContext(ctx, `SELECT fencing_token,health='HEALTHY' FROM environment_resources
 WHERE id=? AND environment_run_id=? AND resource_type='controlled-sql' FOR UPDATE`, id, env).Scan(&token, &healthy)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	var original int64
	var state, launch, linuxID, linuxKind, conclusion string
	var stoppedBeforeStart, settled bool
	err = tx.QueryRowContext(ctx, `SELECT a.status,a.executor_session_epoch,COALESCE(g.launch_id,''),COALESCE(e.evidence_id,''),COALESCE(e.kind,''),
 COALESCE(JSON_CONTAINS_PATH(CAST(e.body AS CHAR),'one','$.stop'),0),COALESCE(r.conclusion,''),p.attempt_id IS NOT NULL
 FROM execution_attempts a LEFT JOIN execution_start_grants g ON g.attempt_id=a.id
 LEFT JOIN execution_safety_evidence e ON e.attempt_id=a.id LEFT JOIN execution_reports r ON r.attempt_id=a.id AND r.report_seq=1
 LEFT JOIN resource_safety_settlements p ON p.attempt_id=a.id
 WHERE a.id=? AND a.execution_unit_id=? AND a.resource_id=? AND a.resource_fencing_token=? FOR UPDATE OF a`, attempt.Int64, unit, id, token).
		Scan(&state, &original, &launch, &linuxID, &linuxKind, &stoppedBeforeStart, &conclusion, &settled)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	var risk bool
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM execution_units u JOIN execution_attempts a ON a.execution_unit_id=u.id
 JOIN execution_start_grants g ON g.attempt_id=a.id LEFT JOIN resource_safety_settlements p ON p.attempt_id=a.id
 WHERE u.environment_run_id=? AND a.id<>? AND p.attempt_id IS NULL)`, env, attempt.Int64).Scan(&risk); err != nil || risk {
		return err
	}
	stopSuffix := false
	if !stopped && ordinal+1 < count && conclusion != "" {
		businessFailed, e := versionBusinessFailure(ctx, tx, job, planKey, attempt.Int64, unit)
		if e != nil {
			return e
		}
		if conclusion != "FINISHED" || businessFailed {
			reason := "INFRASTRUCTURE_FAILURE"
			if conclusion == "FINISHED" {
				reason = "MANIFEST_CASE_FAILURE"
			}
			if err = recordVersionStop(ctx, tx, env, ordinal, attempt.Int64, reason); err != nil {
				return err
			}
			stopSuffix = true
		}
	}
	next := ""
	switch {
	case conclusion == "FINISHED" && linuxKind == result.LinuxGroupExited:
		next = "COMPLETED"
	case conclusion == "FAILED" && (linuxKind == result.LinuxGroupExited || linuxKind == result.NeverStarted && !stoppedBeforeStart):
		next = "FAILED"
	case conclusion == "CANCELLED" && linuxKind == result.LinuxGroupExited:
		next = "CANCELLED"
	case stopped && stoppedBeforeStart && linuxKind == result.NeverStarted:
		next = "CANCELLED"
	case stopped && launch == "" && state == "REVOKED" && (unitState == "CANCELLED" || unitState == "SKIPPED"):
		next = unitState
	default:
		if stopSuffix {
			return tx.Commit()
		}
		return nil
	}
	if !settled {
		var active bool
		if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM controlled_resource_operations o
 JOIN execution_attempts a ON a.id=o.attempt_id
 WHERE a.resource_id=? AND a.resource_fencing_token=? AND o.cleaned_at IS NULL AND (o.attempt_id<>? OR o.launch_id<>?))`, id, token, attempt.Int64, launch).Scan(&active); err != nil || active {
			return err
		}
		res, err := tx.ExecContext(ctx, `UPDATE controlled_resource_operations SET cleaned_at=UTC_TIMESTAMP(6)
 WHERE attempt_id=? AND launch_id=? AND cleaned_at IS NULL`, attempt.Int64, launch)
		if err != nil {
			return err
		}
		removed, err := res.RowsAffected()
		if err != nil {
			return err
		}
		action := "NO_OPEN_OPERATION"
		if removed == 1 {
			action = "CONTROLLED_OPERATION_CLEANED"
		}
		body, err := json.Marshal(resourceProof{Version: 1, Resource: id, Token: token, Environment: env, Unit: unit, Attempt: attempt.Int64,
			OriginalEpoch: original, Launch: launch, LinuxEvidence: linuxID, Disposition: action})
		if err != nil {
			return err
		}
		digest := sha256.Sum256(body)
		if _, err = tx.ExecContext(ctx, `INSERT INTO resource_safety_settlements(attempt_id,resource_id,fencing_token,body,digest,settled_at)
 VALUES(?,?,?,?,?,UTC_TIMESTAMP(6))`, attempt.Int64, id, token, body, digest[:]); err != nil {
			return err
		}
		if stoppedBeforeStart && (state == "AUTHORIZED" || state == "RECONCILING") {
			if _, err = tx.ExecContext(ctx, `UPDATE case_executions SET state='NOT_RUN',reason='JOB_STOP' WHERE execution_unit_id=? AND state='PLANNED'`, unit); err != nil {
				return err
			}
			if _, err = tx.ExecContext(ctx, `UPDATE execution_attempts SET status='CANCELLED' WHERE id=?`, attempt.Int64); err != nil {
				return err
			}
		}
		if unitState != next {
			if _, err = tx.ExecContext(ctx, `UPDATE execution_units SET status=? WHERE id=? AND current_attempt_id=?`, next, unit, attempt.Int64); err != nil {
				return err
			}
		}
	}
	handoff := healthy && !stopped && !stopSuffix && ordinal+1 < count && next == "COMPLETED"
	if handoff {
		if _, err = tx.ExecContext(ctx, `INSERT INTO version_gate_decisions(environment_run_id,predecessor_ordinal,attempt_id,decision,reason,decided_at)
 VALUES(?,?,?,'CONTINUE','PREDECESSOR_SAFE',UTC_TIMESTAMP(6))`, env, ordinal, attempt.Int64); err != nil {
			return err
		}
		if err = changed(tx.ExecContext(ctx, `UPDATE environment_runs SET current_ordinal=current_ordinal+1,status='HANDOFF',next_schedule_at=UTC_TIMESTAMP(6)
 WHERE id=? AND current_ordinal=? AND status='ACTIVE'`, env, ordinal)); err != nil {
			return err
		}
	}
	release := healthy && (stopped || stopSuffix || ordinal == count-1)
	if release {
		if err = changed(tx.ExecContext(ctx, `UPDATE environment_resources SET state='AVAILABLE',environment_run_id=NULL,lease_until=NULL
 WHERE id=? AND environment_run_id=? AND fencing_token=?`, id, env, token)); err != nil {
			return err
		}
		if source == "PLANNER" {
			next = "FAILED"
		} else if stopped {
			next = "CANCELLED"
		}
		if _, err = tx.ExecContext(ctx, `UPDATE environment_runs SET status=? WHERE id=?`, next, env); err != nil {
			return err
		}
	}
	err = tx.Commit()
	if err == nil {
		m := observability.From(ctx)
		if !settled {
			m.Event("resource_settlement", "committed", 1)
		}
		if handoff {
			m.Event("resource_handoff", "committed", 1)
		}
		if release {
			m.Event("resource_release", "committed", 1)
		}
	}
	return err
}
