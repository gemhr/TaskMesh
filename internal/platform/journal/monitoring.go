package journal

import (
	"context"
	"time"
)

func MonitoringKeys() []string {
	return []string{"journal_stored", "journal_running", "journal_uncertain", "journal_observe_only", "journal_done",
		"t8_backlog", "t8_oldest_seconds", "t10_backlog", "t10_observed_oldest_seconds", "t10_without_observation_timestamp"}
}

// MonitoringSnapshot 由 Executor 的超时后台采样调用。读快照不改变 Journal 或上报状态。
func (r *Receiver) MonitoringSnapshot(ctx context.Context) ([]float64, error) {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, classify(err)
	}
	defer tx.Rollback()
	v := make([]float64, 10)
	for i, state := range []string{"STORED", "RUNNING", "UNCERTAIN", "DONE"} {
		index := i
		if i == 3 {
			index = 4
		}
		err = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM (SELECT seq FROM journal_receipts WHERE state=? LIMIT 20001)`, state).Scan(&v[index])
		if err != nil {
			return nil, classify(err)
		}
	}
	err = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM (SELECT seq FROM journal_receipts j JOIN journal_execution e USING(seq)
 WHERE j.state='UNCERTAIN' AND e.reconcile_view='OBSERVE_ONLY' LIMIT 20001)`).Scan(&v[3])
	if err != nil {
		return nil, classify(err)
	}
	var resultOldest, safetyOldest int64
	err = tx.QueryRowContext(ctx, `SELECT COUNT(*),COALESCE(MIN(ended_us),0) FROM (SELECT e.ended_us FROM journal_receipts j JOIN journal_execution e USING(seq)
 WHERE j.state='REPORT_PENDING' LIMIT 20001)`).Scan(&v[5], &resultOldest)
	if err != nil {
		return nil, classify(err)
	}
	err = tx.QueryRowContext(ctx, `SELECT COUNT(*),COALESCE(MIN(observed),0),COALESCE(SUM(observed IS NULL),0)
 FROM (SELECT json_extract(CAST(e.body AS TEXT),'$.observation.observed_us') AS observed FROM journal_safety_evidence e
 LEFT JOIN journal_safety_reporting p USING(seq) WHERE p.acknowledged_us IS NULL LIMIT 20001)`).Scan(&v[7], &safetyOldest, &v[9])
	if err != nil {
		return nil, classify(err)
	}
	now := time.Now().UnixMicro()
	if resultOldest > 0 {
		v[6] = float64(max(0, now-resultOldest)) / 1e6
	}
	if safetyOldest > 0 {
		v[8] = float64(max(0, now-safetyOldest)) / 1e6
	}
	return v, classify(tx.Commit())
}
