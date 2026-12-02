package generation

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/gemhr/TaskMesh/internal/platform/mysql/mysqlquery"
)

// SQLChunk 是单条语句的行上限。所有分块仍使用同一个 T3。
const SQLChunk = 250

func writeChunks(ctx context.Context, tx *sql.Tx, claim Claim, start, end int, node string, epoch int64, digest string, measurement *BatchMeasurement) error {
	q := mysqlquery.New(tx)
	for first := start; first < end; first += SQLChunk {
		last := first + min(SQLChunk, end-first)
		if err := writeChunk(ctx, tx, q, claim, first, last, node, epoch, digest); err != nil {
			return fmt.Errorf("生成范围 [%d,%d): %w", first, last, err)
		}
		if measurement != nil {
			measurement.Chunks++
		}
	}
	return nil
}

func writeChunk(ctx context.Context, tx *sql.Tx, q *mysqlquery.Queries, claim Claim, first, last int, node string, epoch int64, digest string) error {
	count := last - first
	args := make([]any, 0, count*3)
	for key := first; key < last; key++ {
		args = append(args, claim.JobID, claim.BatchNo, key)
	}
	if err := insertChunk(ctx, tx, "INSERT INTO execution_units (job_id,batch_no,plan_key) VALUES ", "(?,?,?)", count, args); err != nil {
		return fmt.Errorf("写入执行单元: %w", err)
	}
	unitKeys := mysqlquery.LookupGenerationUnitsParams{JobID: claim.JobID, BatchNo: claim.BatchNo, FirstKey: int32(first), EndKey: int32(last)}
	units, err := q.LookupGenerationUnits(ctx, unitKeys)
	if err != nil {
		return err
	}
	if len(units) != count {
		return fmt.Errorf("Unit 映射数量 %d，预期 %d", len(units), count)
	}
	unitIDs := make([]int64, count)
	args = args[:0]
	for _, unit := range units {
		index := int(unit.PlanKey) - first
		if index < 0 || index >= count || unitIDs[index] != 0 || unit.ID <= 0 {
			return fmt.Errorf("Unit 映射错误: %d", unit.PlanKey)
		}
		unitIDs[index] = unit.ID
		args = append(args, unit.ID, node, epoch)
	}
	if err = insertChunk(ctx, tx, "INSERT INTO execution_attempts (execution_unit_id,attempt_no,executor_id,executor_session_epoch) VALUES ", "(?,1,?,?)", count, args); err != nil {
		return fmt.Errorf("写入尝试: %w", err)
	}
	attemptKeys := mysqlquery.LookupGenerationAttemptsParams{JobID: claim.JobID, BatchNo: claim.BatchNo,
		FirstKey: int32(first), EndKey: int32(last), ExecutorID: node, ExecutorSessionEpoch: epoch}
	attempts, err := q.LookupGenerationAttempts(ctx, attemptKeys)
	if err != nil {
		return err
	}
	if len(attempts) != count {
		return fmt.Errorf("Attempt 映射数量 %d，预期 %d", len(attempts), count)
	}
	args = args[:0]
	for _, attempt := range attempts {
		index := int(attempt.PlanKey) - first
		if index < 0 || index >= count || unitIDs[index] != attempt.ExecutionUnitID || attempt.ID <= 0 {
			return fmt.Errorf("Attempt 映射错误: %d", attempt.PlanKey)
		}
		unitIDs[index] = 0 // 同一计划键只能被匹配一次
		messageID, body, err := executionEnvelope(claim.JobID, int(attempt.PlanKey), attempt.ExecutionUnitID, attempt.ID, node, epoch, digest)
		if err != nil {
			return err
		}
		args = append(args, messageID, attempt.ID, string(body))
	}
	if err = assignChunk(ctx, tx, claim, attempts); err != nil {
		return err
	}

	if err = insertChunk(ctx, tx, "INSERT INTO outbox_events (message_id,attempt_id,command_kind,envelope) VALUES ", "(?,?,'EXECUTE',?)", count, args); err != nil {
		return fmt.Errorf("写入 Outbox: %w", err)
	}
	return nil
}

// 同一事务已经查证这些 Attempt 属于新插入的 Unit。
// 按主键等值集合锁住这些记录，避免扫描触及其他 Batch 的次级索引间隙。
func assignChunk(ctx context.Context, tx *sql.Tx, claim Claim, attempts []mysqlquery.LookupGenerationAttemptsRow) error {
	count := len(attempts)
	args := make([]any, 0, 3*count+2)
	for _, attempt := range attempts {
		args = append(args, attempt.ExecutionUnitID, attempt.ID)
	}
	args = append(args, claim.JobID, claim.BatchNo)
	for _, attempt := range attempts {
		args = append(args, attempt.ExecutionUnitID)
	}
	query := "UPDATE execution_units FORCE INDEX (PRIMARY) SET current_attempt_id = CASE id " +
		strings.Repeat("WHEN ? THEN ? ", count) + "END, status='DISPATCHED' " +
		"WHERE job_id=? AND batch_no=? AND current_attempt_id IS NULL AND status='PLANNED' AND id IN (" +
		strings.Repeat("?,", count-1) + "?)"
	result, err := tx.ExecContext(ctx, query, args...)
	if err != nil {
		return err
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if changed != int64(count) {
		return fmt.Errorf("更新当前 Attempt %d，预期 %d", changed, count)
	}
	return nil
}

// SQL 仅扩展固定占位符；每次最多 750 参数，信封字段长度由整数、摘要及稳定节点 ID 约束。
func insertChunk(ctx context.Context, tx *sql.Tx, prefix, tuple string, count int, args []any) error {
	result, err := tx.ExecContext(ctx, prefix+strings.Repeat(tuple+",", count-1)+tuple, args...)
	if err != nil {
		return err
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if rows != int64(count) {
		return fmt.Errorf("批量插入 %d 行，预期 %d", rows, count)
	}
	return nil
}

func executionEnvelope(job int64, key int, unit, attempt int64, node string, epoch int64, digest string) (string, []byte, error) {
	messageID := fmt.Sprintf("execute-%d", attempt)
	body, err := json.Marshal(Envelope{Version: 1, Kind: "EXECUTE", MessageID: messageID, UnitID: unit, AttemptID: attempt,
		ExecutorID: node, Epoch: epoch, ManifestID: job, Digest: digest, PlanKey: key})
	return messageID, body, err
}
