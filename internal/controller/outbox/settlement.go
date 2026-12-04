package outbox

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/gemhr/TaskMesh/internal/platform/mysql/mysqlquery"
)

type Observation struct {
	Ownership
	Outcome    string
	ReturnCode uint16
	Reason     string
}

const (
	ObservedRouted     = "ROUTED"
	ObservedNotSent    = "NOT_SENT"
	ObservedUnroutable = "UNROUTABLE"
	ObservedNack       = "NACK"
	ObservedUnknown    = "UNKNOWN"
	ObservedRejected   = "NOT_ACCEPTED"
)

const (
	AlreadySettled  UpdateResult = "ALREADY_SETTLED"
	AlreadyTerminal UpdateResult = "ALREADY_TERMINAL"
	NeedsRecovery   UpdateResult = "NEEDS_RECOVERY"
)

type Verdict struct {
	Decision  UpdateResult
	Original  UpdateResult
	Persisted bool
}

// 根据发布结果选择退避，恢复仍可按业务事实处置原命令。
func (o Observation) baseDelay() time.Duration {
	switch o.Outcome {
	case ObservedUnknown:
		return 30 * time.Second
	case ObservedUnroutable:
		return time.Minute
	case ObservedNack:
		return 5 * time.Second
	case ObservedRejected:
		if o.Reason == "invalid_envelope" {
			return 5 * time.Minute
		}
	}
	return time.Second
}

// retryTime 只对通过当前所有权裁决的失败递增。无效信封挂起至人工修复。
func (o Observation) retryTime(previous int) (seconds int64, manual bool) {
	if o.Outcome == ObservedRejected && o.Reason == "invalid_envelope" {
		return 0, true
	}
	base := min(o.baseDelay()<<min(previous, 11), 30*time.Minute)
	delay := base/2 + time.Duration(rand.Int64N(int64(base/2)+1))
	return max(1, int64(delay/time.Second)), false
}

type outboxState struct {
	exists, eligible, confirmEligible, stopped                    bool
	status, owner, observedOwner, observedOutcome, observedReason string
	observedCode                                                  uint16
	generation, remaining                                         int64
	prior                                                         UpdateResult
	retries                                                       int
}

const readBatchState = `
SELECT o.message_id IS NOT NULL, COALESCE(o.status,''), COALESCE(o.owner,''),
 COALESCE(o.claim_generation,0), COALESCE(TIMESTAMPDIFF(MICROSECOND,UTC_TIMESTAMP(6),o.lease_until),0),
 COALESCE(o.command_kind='EXECUTE' AND a.status='ASSIGNED'
 AND u.current_attempt_id=a.id AND u.status='DISPATCHED' AND (u.kind='INDEPENDENT' OR EXISTS(SELECT 1 FROM dispatchable_resource_attempts ra WHERE ra.attempt_id=a.id))
 AND j.stop_reason IS NULL AND j.status IN ('GENERATING','ACTIVE')
 AND n.session_epoch=a.executor_session_epoch AND n.lease_until>UTC_TIMESTAMP(6),0),
 COALESCE(o.command_kind='EXECUTE' AND (a.status IN ('RECEIVED','AUTHORIZED') OR EXISTS(SELECT 1 FROM execution_reports t WHERE t.attempt_id=a.id))
 AND u.current_attempt_id=a.id AND u.status IN ('DISPATCHED','RUNNING','COMPLETED','FAILED','CANCELLED') AND (u.kind='INDEPENDENT' OR EXISTS(SELECT 1 FROM dispatchable_resource_attempts ra WHERE ra.attempt_id=a.id))
 AND j.stop_reason IS NULL AND j.status IN ('GENERATING','ACTIVE')
 AND n.session_epoch=a.executor_session_epoch AND n.lease_until>UTC_TIMESTAMP(6)
 AND EXISTS(SELECT 1 FROM execution_receipts r WHERE r.message_id=o.message_id AND r.attempt_id=a.id),0),
 COALESCE(o.command_kind='EXECUTE' AND EXISTS(SELECT 1 FROM job_stops s WHERE s.job_id=j.id),0),
 COALESCE(p.owner,''), COALESCE(p.outcome,''), COALESCE(p.reason,''), COALESCE(p.return_code,0), COALESCE(p.decision,''), COALESCE(o.retry_count,0), x.ord
FROM JSON_TABLE(?, '$[*]' COLUMNS (
 ord FOR ORDINALITY, id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin PATH '$.MessageID', gen BIGINT PATH '$.Generation'
)) x LEFT JOIN outbox_events o ON o.message_id=x.id
LEFT JOIN execution_attempts a ON a.id=o.attempt_id
LEFT JOIN execution_units u ON u.id=a.execution_unit_id
LEFT JOIN jobs j ON j.id=u.job_id LEFT JOIN executor_nodes n ON n.id=a.executor_id
LEFT JOIN outbox_publish_observations p ON p.message_id=x.id AND p.claim_generation=x.gen`

type batchReader interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

func readStates(ctx context.Context, db batchReader, keys []Ownership) ([]outboxState, error) {
	payload, err := json.Marshal(keys)
	if err != nil {
		return nil, err
	}
	rows, err := db.QueryContext(ctx, readBatchState, string(payload))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := make([]outboxState, len(keys))
	read := 0
	for rows.Next() {
		var r outboxState
		var ord int
		if err = rows.Scan(&r.exists, &r.status, &r.owner, &r.generation, &r.remaining, &r.eligible, &r.confirmEligible, &r.stopped, &r.observedOwner, &r.observedOutcome, &r.observedReason, &r.observedCode, &r.prior, &r.retries, &ord); err != nil {
			return nil, err
		}
		result[ord-1] = r
		read++
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	if read != len(keys) {
		return nil, errors.New("Outbox 状态批次大小不一致")
	}
	return result, nil
}

func (r outboxState) owns(key Ownership) bool {
	return r.generation == key.Generation && r.owner == key.Owner && r.status == "CLAIMED" && r.remaining > 0
}

// SendWindows 返回数据库租约余量。调用方从查询开始按本地单调时钟扣减已用时间。
// T7 最终裁决业务执行资格。
func (s *Store) SendWindows(ctx context.Context, keys []Ownership) ([]time.Duration, error) {
	rows, err := readStates(ctx, s.db, keys)
	if err != nil {
		return nil, err
	}
	out := make([]time.Duration, len(rows))
	for i, r := range rows {
		if r.eligible && r.owns(keys[i]) {
			out[i] = time.Duration(r.remaining) * time.Microsecond
		}
	}
	return out, nil
}

func (s *Store) SettleBatch(ctx context.Context, batch []Observation) ([]Verdict, ClaimStats, error) {
	var stats ClaimStats
	if len(batch) == 0 || len(batch) > MaxBatch {
		return nil, stats, errors.New("Outbox 回写批次大小无效")
	}
	seen := make(map[string]bool, len(batch))
	for _, o := range batch {
		if o.MessageID == "" || len(o.MessageID) > 64 || o.Owner == "" || len(o.Owner) > 128 || o.Generation < 1 || len(o.Reason) > 64 || seen[o.MessageID] {
			return nil, stats, errors.New("Outbox 回写标识或代次无效")
		}
		switch o.Outcome {
		case ObservedRouted, ObservedNotSent, ObservedUnroutable, ObservedNack, ObservedUnknown, ObservedRejected:
		default:
			return nil, stats, errors.New("Outbox 发布结果无效")
		}
		seen[o.MessageID] = true
	}
	for {
		res, err := s.settleBatch(ctx, batch, &stats)
		if !retry(ctx, stats.Retries, err) {
			return res, stats, err
		}
		stats.Retries++
	}
}

type batchMutation struct {
	ID         string
	Owner      string
	Generation int64
	Status     string
	Delay      int64
	Manual     int
}

type batchAudit struct {
	Observation
	Decision UpdateResult
}

const updateBatchSQL = `
UPDATE outbox_events o JOIN JSON_TABLE(?, '$[*]' COLUMNS (
 id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin PATH '$.ID', owner VARCHAR(128) PATH '$.Owner',
 gen BIGINT PATH '$.Generation', new_status VARCHAR(24) PATH '$.Status', delay_seconds BIGINT PATH '$.Delay', manual INT PATH '$.Manual'
)) x ON x.id=o.message_id
SET o.status=x.new_status, o.owner=NULL,o.lease_until=NULL,
 o.retry_count=IF(x.new_status='PENDING',LEAST(o.retry_count,2147483646)+1,o.retry_count),
 o.next_attempt_at=IF(x.manual=1,'9999-12-31 23:59:59.999999',TIMESTAMPADD(SECOND,x.delay_seconds,UTC_TIMESTAMP(6)))
WHERE o.status='CLAIMED' AND o.owner=CAST(x.owner AS BINARY) AND o.claim_generation=x.gen`

const insertBatchAuditSQL = `
INSERT INTO outbox_publish_observations (message_id,claim_generation,owner,outcome,return_code,reason,decision,recorded_at)
SELECT x.id,x.gen,x.owner,x.outcome,x.code,x.reason,x.decision,UTC_TIMESTAMP(6)
FROM JSON_TABLE(?, '$[*]' COLUMNS (
 id VARCHAR(64) PATH '$.MessageID', gen BIGINT PATH '$.Generation', owner VARCHAR(128) PATH '$.Owner',
 outcome VARCHAR(24) PATH '$.Outcome', code INT PATH '$.ReturnCode', reason VARCHAR(64) PATH '$.Reason',
 decision VARCHAR(24) PATH '$.Decision'
)) x`

func (s *Store) settleBatch(ctx context.Context, batch []Observation, stats *ClaimStats) ([]Verdict, error) {
	keys := make([]Ownership, len(batch))
	ids := make([]string, len(batch))
	for i, o := range batch {
		keys[i], ids[i] = o.Ownership, o.MessageID
	}
	ids = sortedUnique(ids)
	stats.SQL++
	scanStart := time.Now()
	parents, err := mysqlquery.New(s.db).ReadOutboxBatchParents(ctx, ids)
	stats.ScanTime += time.Since(scanStart)
	if err != nil {
		return nil, err
	}
	txStart := time.Now()
	defer func() { stats.TxTime += time.Since(txStart) }()
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return nil, err
	}
	stats.Transactions++
	defer tx.Rollback()
	q := mysqlquery.New(tx)
	if len(parents) > 0 {
		candidates := make([]mysqlquery.ScanDueOutboxRow, len(parents))
		for i, p := range parents {
			candidates[i] = mysqlquery.ScanDueOutboxRow(p)
		}
		if err = lockParents(ctx, q, candidates, stats); err != nil {
			return nil, err
		}
	}
	stats.SQL++
	locked, err := q.LockOutboxBatch(ctx, ids)
	if err != nil {
		return nil, err
	}
	// 锁定读完成后再取 DB 时间和快照，避免等待行锁所花时间被租约校验忽略。
	stats.SQL++
	rows, err := readStates(ctx, tx, keys)
	if err != nil {
		return nil, err
	}
	lockedIDs := make(map[string]bool, len(locked))
	for _, id := range locked {
		lockedIDs[id] = true
	}
	parentIDs := make(map[string]bool, len(parents))
	for _, p := range parents {
		parentIDs[p.MessageID] = true
	}
	res := make([]Verdict, len(batch))
	updates := make([]batchMutation, 0, len(batch))
	audits := make([]batchAudit, 0, len(batch))
	for i, r := range rows {
		o := batch[i]
		if !lockedIDs[o.MessageID] || !parentIDs[o.MessageID] || !r.exists {
			res[i] = Verdict{Decision: StateConflict}
			continue
		}
		if r.prior != "" {
			if r.same(o) {
				res[i] = Verdict{Decision: AlreadySettled, Original: r.prior, Persisted: true}
			} else {
				res[i] = Verdict{Decision: StateConflict}
			}
			continue
		}
		decision := OwnershipLost
		switch {
		case r.generation < o.Generation:
			res[i] = Verdict{Decision: StateConflict}
			continue
		case r.generation == o.Generation && r.status == "CLAIMED" && r.owner != o.Owner:
			res[i] = Verdict{Decision: OwnershipLost}
			continue
		case r.owns(o.Ownership) && (r.eligible || o.Outcome == ObservedRouted && (r.confirmEligible || r.stopped)):
			mutation := batchMutation{ID: o.MessageID, Owner: o.Owner, Generation: o.Generation, Status: string(Retry)}
			delay, manual := o.retryTime(r.retries)
			mutation.Delay = delay
			if manual {
				mutation.Manual = 1
			}
			if o.Outcome == ObservedRouted {
				mutation.Status, mutation.Delay, mutation.Manual = string(Published), 0, 0
			}
			updates = append(updates, mutation)
			decision = Updated
		case r.generation == o.Generation && (r.status == "PUBLISHED" || r.status == "VOID"):
			decision = AlreadyTerminal
		case r.generation == o.Generation && (r.status != "CLAIMED" || r.owns(o.Ownership)):
			decision = StateConflict
		}
		audits = append(audits, batchAudit{Observation: o, Decision: decision})
		res[i] = Verdict{Decision: decision, Persisted: true}
	}
	if len(updates) > 0 {
		stats.SQL++
		if err = executeBatch(ctx, tx, updateBatchSQL, updates, len(updates)); err != nil {
			return nil, err
		}
	}
	if len(audits) > 0 {
		stats.SQL++
		auditStart := time.Now()
		err = executeBatch(ctx, tx, insertBatchAuditSQL, audits, len(audits))
		stats.AuditTime += time.Since(auditStart)
		if err != nil {
			return nil, err
		}
	}
	commitStart := time.Now()
	err = tx.Commit()
	stats.CommitTime += time.Since(commitStart)
	if err != nil {
		return nil, errors.Join(ErrCommitUnknown, err)
	}
	stats.Commits++
	return res, nil
}

func executeBatch(ctx context.Context, tx *sql.Tx, query string, payload any, expected int) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, query, string(data))
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != int64(expected) {
		return fmt.Errorf("Outbox 批量写入 %d，预期 %d", n, expected)
	}
	return nil
}

func (r outboxState) same(o Observation) bool {
	return r.observedOwner == o.Owner && r.observedOutcome == o.Outcome && r.observedReason == o.Reason && r.observedCode == o.ReturnCode
}

// ResolveBatch 在提交未知后重读主库。观察缺失且持有有效认领时，可以用原观察重试。
func (s *Store) ResolveBatch(ctx context.Context, batch []Observation) ([]Verdict, error) {
	keys := make([]Ownership, len(batch))
	for i, o := range batch {
		keys[i] = o.Ownership
	}
	rows, err := readStates(ctx, s.db, keys)
	if err != nil {
		return nil, err
	}
	out := make([]Verdict, len(rows))
	for i, r := range rows {
		o := batch[i]
		switch {
		case r.prior != "" && r.same(o):
			out[i] = Verdict{Decision: r.prior, Persisted: true}
		case r.prior != "":
			out[i] = Verdict{Decision: StateConflict}
		case r.exists && r.generation == o.Generation && (r.status == "PUBLISHED" || r.status == "VOID"):
			out[i] = Verdict{Decision: AlreadyTerminal}
		case !r.exists || (r.generation == o.Generation && r.status != "CLAIMED"):
			out[i] = Verdict{Decision: StateConflict}
		case !r.owns(o.Ownership):
			out[i] = Verdict{Decision: OwnershipLost}
		default:
			out[i] = Verdict{Decision: NeedsRecovery}
		}
	}
	return out, nil
}
