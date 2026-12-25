package aggregation

import (
	"context"
	"database/sql"
	"fmt"
)

type CaseResult struct {
	Ordinal  int    `json:"case_ordinal"`
	Outcome  string `json:"outcome"`
	Archived bool   `json:"archived"`
}

type CasePage struct {
	Items     []CaseResult `json:"items"`
	NextAfter *int         `json:"next_after,omitempty"`
}

// CaseHistory 在同一语句快照内读取冷热两侧，避免搬移提交时漏读或重读。
func (q *Query) CaseHistory(ctx context.Context, job, unit, attempt, after int64, limit int) (CasePage, error) {
	if job < 1 || unit < 1 || attempt < 1 || after < -1 || limit < 1 || limit > 200 {
		return CasePage{}, ErrPage
	}
	rows, err := q.db.QueryContext(ctx, `WITH owned AS (
 SELECT a.id FROM execution_attempts a JOIN execution_units u ON u.id=a.execution_unit_id
 WHERE a.id=? AND u.id=? AND u.job_id=?
 ), combined AS (
 (SELECT case_ordinal,outcome,FALSE AS archived FROM case_result_history
  WHERE attempt_id=(SELECT id FROM owned) AND case_ordinal>? ORDER BY case_ordinal LIMIT ?)
 UNION ALL
 (SELECT case_ordinal,outcome,TRUE AS archived FROM archived_case_result_history
  WHERE attempt_id=(SELECT id FROM owned) AND case_ordinal>? ORDER BY case_ordinal LIMIT ?)
 )
 SELECT c.case_ordinal,c.outcome,COALESCE(c.archived,FALSE) FROM owned o
 LEFT JOIN combined c ON TRUE ORDER BY c.case_ordinal LIMIT ?`, attempt, unit, job, after, limit+1, after, limit+1, limit+1)
	p := CasePage{Items: make([]CaseResult, 0, limit)}
	if err != nil {
		return p, err
	}
	defer rows.Close()
	if !rows.Next() {
		if err = rows.Err(); err != nil {
			return p, err
		}
		return p, sql.ErrNoRows
	}
	previous := after
	for {
		var ordinal sql.NullInt64
		var outcome sql.NullString
		var archived bool
		if err = rows.Scan(&ordinal, &outcome, &archived); err != nil {
			return p, err
		}
		if !ordinal.Valid {
			break
		}
		if ordinal.Int64 <= previous {
			return p, fmt.Errorf("duplicate case history for attempt %d ordinal %d", attempt, ordinal.Int64)
		}
		previous = ordinal.Int64
		if len(p.Items) == limit {
			p.NextAfter = &p.Items[limit-1].Ordinal
			break
		}
		p.Items = append(p.Items, CaseResult{int(ordinal.Int64), outcome.String, archived})
		if !rows.Next() {
			break
		}
	}
	return p, rows.Err()
}

// SharedJobOperation 供可信 Job 读取方核对共享提交身份。
func (q *Query) SharedJobOperation(ctx context.Context, key string) (int64, string, string, error) {
	var id int64
	var digest, status string
	err := q.db.QueryRowContext(ctx, "SELECT id,request_digest,status FROM jobs WHERE caller_scope='shared-job-api' AND request_key=?", key).Scan(&id, &digest, &status)
	return id, digest, status, err
}
