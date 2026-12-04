package session

import (
	"context"
	"database/sql"
	"encoding/json"

	pb "github.com/gemhr/TaskMesh/gen/taskmesh/control/v1"
	"github.com/gemhr/TaskMesh/internal/platform/result"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func recordCaseResults(ctx context.Context, tx *sql.Tx, kind string, x *pb.ExecutionReport, conclusion string, current bool) error {
	var data result.ExecutionResult
	if err := json.Unmarshal(x.ResultBody, &data); err != nil {
		return err
	}
	if kind == "INDEPENDENT" {
		if len(data.CaseOutcomes) > 0 {
			return status.Error(codes.InvalidArgument, "independent result has no planned case range")
		}
		return nil
	}
	var count int
	if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM case_executions WHERE execution_unit_id=?", x.ExecutionUnitId).Scan(&count); err != nil {
		return err
	}
	if len(data.CaseOutcomes) > count || conclusion == "FINISHED" && len(data.CaseOutcomes) != count {
		return status.Error(codes.FailedPrecondition, "case result range differs from plan")
	}
	for _, v := range data.CaseOutcomes {
		switch v {
		case "PASS", "FAIL", "SKIPPED":
		case "":
			if conclusion == "FINISHED" {
				return status.Error(codes.FailedPrecondition, "missing final case result")
			}
		default:
			return status.Error(codes.InvalidArgument, "unknown case outcome")
		}
	}
	if count == 0 {
		return nil
	}
	if len(data.CaseOutcomes) > 0 {
		raw, err := json.Marshal(data.CaseOutcomes)
		if err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO case_result_history(attempt_id,execution_unit_id,case_ordinal,outcome)
 SELECT ?,?,c.ord-1,c.outcome FROM JSON_TABLE(?,'$[*]' COLUMNS(ord FOR ORDINALITY,outcome VARCHAR(8) PATH '$')) c
 WHERE c.outcome<>''`, x.AttemptId, x.ExecutionUnitId, string(raw)); err != nil {
			return err
		}
	}
	if !current {
		return nil
	}
	_, err := tx.ExecContext(ctx, `UPDATE case_executions c LEFT JOIN case_result_history h ON h.attempt_id=? AND h.case_ordinal=c.case_ordinal
 SET c.state=IF(h.outcome IS NULL,'INCOMPLETE','RECORDED'),c.outcome=h.outcome,c.reason=IF(h.outcome IS NULL,'MISSING_RESULT',NULL)
 WHERE c.execution_unit_id=?`, x.AttemptId, x.ExecutionUnitId)
	return err
}
