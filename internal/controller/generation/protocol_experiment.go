package generation

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/gemhr/TaskMesh/internal/platform/mysql/mysqlquery"
)

// 这条逐行路径仅用于隔离客户端协议差异。
func writeRows(ctx context.Context, tx *sql.Tx, claim Claim, start, end int, node string, epoch int64, digest string, prepare bool) error {
	statements := &transactionStatements{Tx: tx}
	if prepare {
		statements.statements = make(map[string]*sql.Stmt, 4)
		defer statements.close()
	}
	q := mysqlquery.New(statements)
	for key := start; key < end; key++ {
		unit, err := q.InsertGenerationUnit(ctx, mysqlquery.InsertGenerationUnitParams{JobID: claim.JobID, BatchNo: claim.BatchNo, PlanKey: int32(key)})
		if err != nil {
			return err
		}
		attempt, err := q.InsertGenerationAttempt(ctx, mysqlquery.InsertGenerationAttemptParams{ExecutionUnitID: unit, ExecutorID: node, ExecutorSessionEpoch: epoch})
		if err != nil {
			return err
		}
		changed, err := q.AssignGenerationAttempt(ctx, mysqlquery.AssignGenerationAttemptParams{ID: unit, CurrentAttemptID: sql.NullInt64{Int64: attempt, Valid: true}, AssignedAttempt: attempt})
		if err != nil {
			return err
		}
		if changed != 1 {
			return errors.New("当前尝试绑定失败")
		}
		messageID, envelope, err := executionEnvelope(claim.JobID, key, unit, attempt, node, epoch, digest)
		if err != nil {
			return err
		}
		if err = q.InsertGenerationOutbox(ctx, mysqlquery.InsertGenerationOutboxParams{MessageID: messageID, AttemptID: attempt, Envelope: envelope}); err != nil {
			return err
		}
	}
	return nil
}

// 四条固定业务写语句仅在当前 T3 与其物理连接内复用。
type transactionStatements struct {
	*sql.Tx
	statements map[string]*sql.Stmt
}

func (p *transactionStatements) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	// MySQL JSON 接收 UTF-8 文本。文本协议将 []byte 编码为 binary。
	for index, arg := range args {
		if body, ok := arg.(json.RawMessage); ok {
			args[index] = string(body)
		}
	}
	if p.statements == nil {
		return p.Tx.ExecContext(ctx, query, args...)
	}
	stmt := p.statements[query]
	if stmt == nil {
		var err error
		stmt, err = p.Tx.PrepareContext(ctx, query)
		if err != nil {
			return nil, err
		}
		p.statements[query] = stmt
	}
	return stmt.ExecContext(ctx, args...)
}
func (p *transactionStatements) close() {
	for _, stmt := range p.statements {
		_ = stmt.Close()
	}
}
