package aggregation

import (
	"context"
	"database/sql"
	"errors"

	"github.com/gemhr/TaskMesh/internal/controller/jobstop"
)

func readStopProgress(ctx context.Context, tx *sql.Tx, p *Progress) error {
	fact, err := jobstop.Read(ctx, tx, p.JobID, p.Status)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	p.Stop = &fact
	p.PlanningClosed = p.PlanningClosed || fact.ScopeClosed
	err = tx.QueryRowContext(ctx, `SELECT s.sweep_done,
 IF(s.sweep_done,0,(SELECT COUNT(*) FROM execution_units WHERE job_id=s.job_id AND plan_key>s.sweep_after)),
 (SELECT COUNT(*) FROM execution_attempts a JOIN execution_units u ON u.id=a.execution_unit_id
 JOIN execution_start_grants g ON g.attempt_id=a.id LEFT JOIN execution_safety_evidence e ON e.attempt_id=a.id
 LEFT JOIN resource_safety_settlements p ON p.attempt_id=a.id WHERE u.job_id=s.job_id AND IF(u.kind='VERSION',p.attempt_id IS NULL,COALESCE(e.decision,'')<>'SAFE'))
 FROM job_stops s WHERE s.job_id=?`, p.JobID).
		Scan(&p.StopSweepDone, &p.StopUnitsUnscanned, &p.StopGrantsToReconcile)
	if err != nil {
		return err
	}
	if p.Status == "CANCELLING" || p.Status == "FAILING" {
		if !p.PlanningClosed {
			p.StopBlockers = append(p.StopBlockers, "PLANNING_OPEN")
		}
		if !p.StopSweepDone {
			p.StopBlockers = append(p.StopBlockers, "CENTER_SWEEP_PENDING")
		}
		if p.SafetyPending > 0 {
			p.StopBlockers = append(p.StopBlockers, "SAFETY_EVIDENCE_PENDING")
		}
		if p.HistoricalRisk > 0 {
			p.StopBlockers = append(p.StopBlockers, "HISTORICAL_EXECUTION_PENDING")
		}
		if p.ResourcePending > 0 {
			p.StopBlockers = append(p.StopBlockers, "RESOURCE_SAFETY_PENDING")
		}
		if p.TransportPending > 0 {
			p.StopBlockers = append(p.StopBlockers, "TRANSPORT_PENDING")
		}
		if p.AwaitingResult > 0 {
			p.StopBlockers = append(p.StopBlockers, "BUSINESS_RESULT_PENDING")
		}
		if len(p.StopBlockers) == 0 {
			p.StopBlockers = append(p.StopBlockers, "TERMINAL_AGGREGATION_PENDING")
		}
	}
	return nil
}

func readEvidenceProgress(ctx context.Context, tx *sql.Tx, p *Progress) error {
	return tx.QueryRowContext(ctx, `SELECT COUNT(e.attempt_id),COALESCE(SUM(e.decision='SAFE' OR p.attempt_id IS NOT NULL),0),
 COALESCE(SUM(g.attempt_id IS NOT NULL AND IF(u.kind='VERSION',p.attempt_id IS NULL,COALESCE(e.decision,'')<>'SAFE') AND NOT (u.current_attempt_id <=> a.id)),0),
 COALESCE(SUM(g.attempt_id IS NOT NULL AND IF(u.kind='VERSION',p.attempt_id IS NULL,COALESCE(e.decision,'')<>'SAFE') AND
 (a.status='RECONCILING' OR n.session_epoch<>a.executor_session_epoch OR n.lease_until<=UTC_TIMESTAMP(6))),0),
 COALESCE(SUM(g.attempt_id IS NOT NULL AND u.kind='VERSION' AND p.attempt_id IS NULL),0)
 FROM execution_units u JOIN execution_attempts a ON a.execution_unit_id=u.id
 JOIN executor_nodes n ON n.id=a.executor_id LEFT JOIN execution_start_grants g ON g.attempt_id=a.id
 LEFT JOIN execution_safety_evidence e ON e.attempt_id=a.id
 LEFT JOIN resource_safety_settlements p ON p.attempt_id=a.id WHERE u.job_id=?`, p.JobID).
		Scan(&p.SafetyReceived, &p.SafetyDecided, &p.HistoricalRisk, &p.ReconcilePending, &p.ResourcePending)
}
