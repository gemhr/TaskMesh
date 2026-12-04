package aggregation

import (
	"context"
	"database/sql"
	"encoding/hex"
	"errors"

	"github.com/gemhr/TaskMesh/internal/controller/jobstop"
)

type Query struct{ db *sql.DB }

func New(db *sql.DB) *Query { return &Query{db: db} }

type Progress struct {
	Stop                  *jobstop.Fact `json:"stop,omitempty"`
	StopSweepDone         bool          `json:"stop_sweep_done"`
	StopUnitsUnscanned    int64         `json:"stop_units_unscanned"`
	StopGrantsToReconcile int64         `json:"stop_grants_to_reconcile"`
	StopBlockers          []string      `json:"stop_blockers,omitempty"`

	JobID              int64  `json:"job_id"`
	Status             string `json:"status"`
	StopReason         string `json:"stop_reason,omitempty"`
	ManifestPublished  bool   `json:"manifest_published"`
	Planned            int64  `json:"planned"`
	Generated          int64  `json:"generated"`
	BatchesDone        int64  `json:"batches_done"`
	BatchesFailed      int64  `json:"batches_failed"`
	BatchesDisposed    int64  `json:"batches_disposed"`
	GenerationComplete bool   `json:"generation_complete"`
	PlanningClosed     bool   `json:"planning_closed"`
	ExecutionSettled   bool   `json:"execution_settled"`
	Waiting            int64  `json:"waiting"`
	Running            int64  `json:"running"`
	Authorized         int64  `json:"authorized"`
	SettledResults     int64  `json:"settled_results"`
	Success            int64  `json:"success"`
	Failed             int64  `json:"failed"`
	Cancelled          int64  `json:"cancelled"`
	NotRun             int64  `json:"not_run"`
	Unresolved         int64  `json:"unresolved"`
	SafetyPending      int64  `json:"safety_pending"`
	SafetyReceived     int64  `json:"safety_received_attempts"`
	SafetyDecided      int64  `json:"safety_decided_attempts"`
	HistoricalRisk     int64  `json:"historical_risk_attempts"`
	ReconcilePending   int64  `json:"reconcile_pending_attempts"`
	EnvironmentsOpen   int64  `json:"environments_open"`
	CasesRecorded      int64  `json:"cases_recorded"`
	CasesFailed        int64  `json:"cases_failed"`
	CasesNotRun        int64  `json:"cases_not_run"`
	CasesIncomplete    int64  `json:"cases_incomplete"`
	ResourcePending    int64  `json:"resource_pending_attempts"`
	TransportPending   int64  `json:"transport_pending"`
	AwaitingResult     int64  `json:"awaiting_result_after_safety"`
	UnsettledUnits     int64  `json:"unsettled_units"`
}

const jobFacts = `
 SELECT j.id,j.status,COALESCE(j.stop_reason,''),m.job_id IS NOT NULL,
 COALESCE(m.item_count,0),COALESCE(m.batch_size,0),j.generated_at IS NOT NULL
 FROM jobs j LEFT JOIN manifests m ON m.job_id=j.id WHERE j.id=?`

const batchFacts = `
 SELECT COUNT(*),COALESCE(SUM(status='DONE'),0),COALESCE(SUM(status='FAILED'),0),
 COALESCE(SUM(status IN ('DONE','FAILED','ABORTED','CANCELLED')),0)
 FROM job_batches WHERE job_id=?`

const unitSafety = `(u.kind='VERSION' AND EXISTS(SELECT 1 FROM environment_runs env LEFT JOIN environment_resources rr ON rr.environment_run_id=env.id
 WHERE env.id=u.environment_run_id AND (env.status NOT IN ('COMPLETED','FAILED','CANCELLED','SKIPPED') OR rr.id IS NOT NULL))) OR (u.current_attempt_id IS NULL AND u.status NOT IN ` + terminalUnits + `) OR EXISTS(
 SELECT 1 FROM execution_attempts prior LEFT JOIN execution_start_grants g ON g.attempt_id=prior.id
 LEFT JOIN execution_safety_evidence e ON e.attempt_id=prior.id
 LEFT JOIN resource_safety_settlements p ON p.attempt_id=prior.id
 WHERE prior.execution_unit_id=u.id AND ((g.attempt_id IS NOT NULL AND IF(u.kind='VERSION',p.attempt_id IS NULL,COALESCE(e.decision,'')<>'SAFE')) OR
 (g.attempt_id IS NULL AND prior.status<>'REVOKED')))`

const unitFacts = `
 SELECT COUNT(*),
 COALESCE(SUM(r.attempt_id IS NULL AND (u.status='PLANNED' OR
  (u.status='DISPATCHED' AND COALESCE(a.status,'') IN ('','ASSIGNED','RECEIVED')))),0),
 COALESCE(SUM(r.attempt_id IS NULL AND (u.status IN ('DISPATCHED','RUNNING') AND a.status='RUNNING' AND current_e.attempt_id IS NULL)),0),
 COALESCE(SUM(r.attempt_id IS NULL AND u.status IN ('DISPATCHED','RUNNING') AND a.status='AUTHORIZED' AND current_e.attempt_id IS NULL),0),
 COUNT(r.attempt_id),
 COALESCE(SUM(r.attempt_id IS NOT NULL AND JSON_UNQUOTE(JSON_EXTRACT(CAST(r.result_body AS CHAR),'$.Outcome'))='SUCCESS'),0),
 COALESCE(SUM(r.attempt_id IS NOT NULL AND r.conclusion='CANCELLED'),0),
 COALESCE(SUM(u.status IN ('SKIPPED','CANCELLED') AND NOT EXISTS(
  SELECT 1 FROM execution_attempts prior LEFT JOIN execution_safety_evidence e ON e.attempt_id=prior.id
  LEFT JOIN execution_start_grants g ON g.attempt_id=prior.id
 LEFT JOIN resource_safety_settlements p ON p.attempt_id=prior.id WHERE prior.execution_unit_id=u.id
  AND ((prior.status<>'REVOKED' OR g.attempt_id IS NOT NULL) AND
  NOT (COALESCE(e.kind,'')='NEVER_STARTED' AND IF(u.kind='VERSION',p.attempt_id IS NOT NULL,COALESCE(e.decision,'')='SAFE'))))),0),
 COALESCE(SUM(` + unitSafety + `),0),COALESCE(SUM(u.status NOT IN ` + terminalUnits + `),0),
 COALESCE(SUM(r.attempt_id IS NULL AND current_e.kind='LINUX_GROUP_EXITED' AND current_e.decision='SAFE'),0)
 FROM execution_units u
 LEFT JOIN execution_attempts a ON a.id=u.current_attempt_id AND a.execution_unit_id=u.id
 LEFT JOIN execution_reports r ON r.attempt_id=a.id AND r.report_seq=1
 LEFT JOIN execution_safety_evidence current_e ON current_e.attempt_id=a.id
 WHERE u.job_id=?`

func (q *Query) Progress(ctx context.Context, id int64) (Progress, error) {
	var p Progress
	tx, err := q.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return p, err
	}
	defer tx.Rollback()
	var batchSize, batches int64
	var generatedMark bool
	if err = tx.QueryRowContext(ctx, jobFacts, id).Scan(&p.JobID, &p.Status, &p.StopReason, &p.ManifestPublished, &p.Planned, &batchSize, &generatedMark); err != nil {
		return p, err
	}
	if err = tx.QueryRowContext(ctx, batchFacts, id).Scan(&batches, &p.BatchesDone, &p.BatchesFailed, &p.BatchesDisposed); err != nil {
		return p, err
	}
	if err = tx.QueryRowContext(ctx, unitFacts, id).Scan(&p.Generated, &p.Waiting, &p.Running, &p.Authorized, &p.SettledResults, &p.Success, &p.Cancelled, &p.NotRun, &p.SafetyPending, &p.UnsettledUnits, &p.AwaitingResult); err != nil {
		return p, err
	}
	if err = readEvidenceProgress(ctx, tx, &p); err != nil {
		return p, err
	}
	if err = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM execution_units u JOIN execution_attempts a ON a.execution_unit_id=u.id
 JOIN outbox_events o ON o.attempt_id=a.id WHERE u.job_id=? AND o.status IN ('PENDING','CLAIMED')`, id).Scan(&p.TransportPending); err != nil {
		return p, err
	}
	p.Failed = p.SettledResults - p.Success - p.Cancelled
	p.Unresolved = p.Generated - p.SettledResults - p.NotRun
	if p.ManifestPublished && batchSize > 0 {
		expected := (p.Planned + batchSize - 1) / batchSize
		p.GenerationComplete = generatedMark && batches == expected && p.BatchesDone == expected && p.Generated == p.Planned
		p.PlanningClosed = batches == expected && p.BatchesDisposed == expected
	}
	if p.StopReason != "" {
		if err = readStopProgress(ctx, tx, &p); err != nil {
			return p, err
		}
	}
	if err = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM environment_runs e LEFT JOIN environment_resources r ON r.environment_run_id=e.id
 WHERE e.job_id=? AND (e.status NOT IN ('COMPLETED','FAILED','CANCELLED','SKIPPED') OR r.id IS NOT NULL)`, id).Scan(&p.EnvironmentsOpen); err != nil {
		return p, err
	}
	if err = tx.QueryRowContext(ctx, `SELECT COALESCE(SUM(c.state='RECORDED'),0),COALESCE(SUM(c.outcome='FAIL'),0),
 COALESCE(SUM(c.state='NOT_RUN'),0),COALESCE(SUM(c.state='INCOMPLETE'),0)
 FROM execution_units u JOIN case_executions c ON c.execution_unit_id=u.id WHERE u.job_id=?`, id).
		Scan(&p.CasesRecorded, &p.CasesFailed, &p.CasesNotRun, &p.CasesIncomplete); err != nil {
		return p, err
	}
	p.ExecutionSettled = p.EnvironmentsOpen == 0 && p.SafetyPending == 0 && p.UnsettledUnits == 0 && p.TransportPending == 0
	return p, tx.Commit()
}

type Unit struct {
	UnitID           int64  `json:"unit_id"`
	PlanKey          int    `json:"plan_key"`
	Status           string `json:"status"`
	CurrentAttemptID *int64 `json:"current_attempt_id,omitempty"`
	AttemptID        *int64 `json:"attempt_id,omitempty"`
	AttemptStatus    string `json:"attempt_status,omitempty"`
	Outcome          string `json:"outcome,omitempty"`
	ReportDigest     string `json:"report_sha256,omitempty"`
	SafetyPending    bool   `json:"safety_pending"`
	SafetyKind       string `json:"safety_kind,omitempty"`
	SafetyDecision   string `json:"safety_decision,omitempty"`
	SafetyDigest     string `json:"safety_sha256,omitempty"`
}

type Page struct {
	Items     []Unit `json:"items"`
	NextAfter *int64 `json:"next_after,omitempty"`
}

var ErrPage = errors.New("invalid job page")

const unitPage = `
 SELECT u.id,u.plan_key,u.status,u.current_attempt_id,a.id,COALESCE(a.status,''),
 COALESCE(JSON_UNQUOTE(JSON_EXTRACT(CAST(r.result_body AS CHAR),'$.Outcome')),''),r.digest,` + unitSafety + `,COALESCE(e.kind,''),COALESCE(e.decision,''),COALESCE(LOWER(HEX(e.digest)),'')
 FROM execution_units u LEFT JOIN execution_attempts a ON a.id=u.current_attempt_id AND a.execution_unit_id=u.id
 LEFT JOIN execution_reports r ON r.attempt_id=a.id AND r.report_seq=1 LEFT JOIN execution_safety_evidence e ON e.attempt_id=a.id
 WHERE u.job_id=? AND u.plan_key>? AND (?=FALSE OR r.attempt_id IS NOT NULL) ORDER BY u.plan_key LIMIT ?`

const attemptPage = `
 SELECT u.id,u.plan_key,u.status,u.current_attempt_id,a.id,a.status,
 COALESCE(JSON_UNQUOTE(JSON_EXTRACT(CAST(r.result_body AS CHAR),'$.Outcome')),''),r.digest,` + unitSafety + `,COALESCE(e.kind,''),COALESCE(e.decision,''),COALESCE(LOWER(HEX(e.digest)),'')
 FROM execution_attempts a JOIN execution_units u ON u.id=a.execution_unit_id
 LEFT JOIN execution_reports r ON r.attempt_id=a.id AND r.report_seq=1 LEFT JOIN execution_safety_evidence e ON e.attempt_id=a.id
 WHERE u.job_id=? AND u.id=? AND a.id>? ORDER BY a.id LIMIT ?`

// Units projects at most one result per planned Unit; after is the immutable Plan Key.
func (q *Query) Units(ctx context.Context, job, after int64, limit int) (Page, error) {
	if job < 1 || after < -1 || limit < 1 || limit > 200 {
		return Page{}, ErrPage
	}
	return q.page(ctx, limit, false, unitPage, job, after, false, limit+1)
}

// Attempts lists historical and current attempts of one Unit, by Attempt ID.
func (q *Query) Results(ctx context.Context, job, after int64, limit int) (Page, error) {
	if job < 1 || after < -1 || limit < 1 || limit > 200 {
		return Page{}, ErrPage
	}
	return q.page(ctx, limit, false, unitPage, job, after, true, limit+1)
}

func (q *Query) Attempts(ctx context.Context, job, unit, after int64, limit int) (Page, error) {
	if job < 1 || unit < 1 || after < 0 || limit < 1 || limit > 200 {
		return Page{}, ErrPage
	}
	return q.page(ctx, limit, true, attemptPage, job, unit, after, limit+1)
}

func (q *Query) page(ctx context.Context, limit int, history bool, query string, args ...any) (Page, error) {
	p := Page{Items: make([]Unit, 0, limit)}
	rows, err := q.db.QueryContext(ctx, query, args...)
	if err != nil {
		return p, err
	}
	defer rows.Close()
	for rows.Next() {
		var u Unit
		var digest []byte
		if err = rows.Scan(&u.UnitID, &u.PlanKey, &u.Status, &u.CurrentAttemptID, &u.AttemptID, &u.AttemptStatus, &u.Outcome, &digest, &u.SafetyPending, &u.SafetyKind, &u.SafetyDecision, &u.SafetyDigest); err != nil {
			return p, err
		}
		if len(p.Items) == limit {
			last := p.Items[len(p.Items)-1]
			if history {
				p.NextAfter = last.AttemptID
			} else {
				cursor := int64(last.PlanKey)
				p.NextAfter = &cursor
			}
			break
		}
		u.ReportDigest = hex.EncodeToString(digest)
		p.Items = append(p.Items, u)
	}
	return p, rows.Err()
}
