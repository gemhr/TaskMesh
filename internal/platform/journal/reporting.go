package journal

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
)

const schemaV4 = `
CREATE TABLE journal_reporting (
 seq INTEGER PRIMARY KEY REFERENCES journal_execution(seq),
 failures INTEGER NOT NULL DEFAULT 0,
 next_us INTEGER NOT NULL DEFAULT 0,
 diagnostic TEXT NOT NULL DEFAULT '',
 blocked INTEGER NOT NULL DEFAULT 0 CHECK(blocked IN (0,1)),
 acknowledged_us INTEGER,
 report_digest BLOB CHECK(report_digest IS NULL OR length(report_digest)=32)
) STRICT;
PRAGMA user_version=4;
`

type ReportCandidate struct {
	Seq      int64
	Failures int
}

func (r *Receiver) DueReports(ctx context.Context, after, through, now int64, limit int) ([]ReportCandidate, error) {
	if limit < 1 || limit > MaxBatch {
		return nil, errors.New("无效回传分页大小")
	}
	rows, err := r.db.QueryContext(ctx, `SELECT j.seq,coalesce(p.failures,0) FROM journal_receipts j
 LEFT JOIN journal_reporting p USING(seq) WHERE j.state='REPORT_PENDING' AND j.seq>? AND j.seq<=?
 AND coalesce(p.blocked,0)=0 AND coalesce(p.next_us,0)<=? ORDER BY j.seq LIMIT ?`, after, through, now, limit)
	if err != nil {
		return nil, classify(err)
	}
	defer rows.Close()
	out := make([]ReportCandidate, 0, limit)
	for rows.Next() {
		var x ReportCandidate
		if err = rows.Scan(&x.Seq, &x.Failures); err != nil {
			return nil, classify(err)
		}
		out = append(out, x)
	}
	return out, classify(rows.Err())
}

func (r *Receiver) ReportReceipt(ctx context.Context, seq int64) (Receipt, error) {
	return scanReceipt(r.db.QueryRowContext(ctx, `SELECT seq,message_id,body,digest,state,stored_us
 FROM journal_receipts WHERE seq=? AND state='REPORT_PENDING'`, seq))
}

func (r *Receiver) DeferReport(ctx context.Context, seq, next int64, diagnostic string, blocked bool) error {
	_, err := r.db.ExecContext(ctx, `INSERT INTO journal_reporting(seq,failures,next_us,diagnostic,blocked)
 SELECT seq,1,?,?,? FROM journal_receipts WHERE seq=? AND state='REPORT_PENDING'
 ON CONFLICT(seq) DO UPDATE SET failures=min(failures+1,2147483647),
 next_us=excluded.next_us,diagnostic=excluded.diagnostic,blocked=excluded.blocked
 WHERE acknowledged_us IS NULL`, next, diagnostic, blocked, seq)
	return classify(err)
}

// ConfirmReport is only called after verifying the authoritative T8 receipt.
func (r *Receiver) ConfirmReport(ctx context.Context, seq int64, launch string, localDigest, reportDigest []byte, now int64) error {
	if len(localDigest) != sha256.Size || len(reportDigest) != sha256.Size {
		return errors.New("非法回传摘要")
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return classify(err)
	}
	defer tx.Rollback()
	var state string
	var persisted []byte
	if err = tx.QueryRowContext(ctx, `SELECT j.state,p.report_digest FROM journal_receipts j
 JOIN journal_execution e USING(seq) LEFT JOIN journal_reporting p USING(seq)
 WHERE j.seq=? AND e.launch_id=? AND e.result_digest=?`, seq, launch, localDigest).Scan(&state, &persisted); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrExecutionChanged
		}
		return classify(err)
	}
	if state == "DONE" && bytes.Equal(persisted, reportDigest) {
		return nil
	}
	if state != "REPORT_PENDING" {
		return ErrExecutionChanged
	}
	if err = executionChanged(tx.ExecContext(ctx, `UPDATE journal_receipts SET state='DONE' WHERE seq=? AND state='REPORT_PENDING'`, seq)); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO journal_reporting(seq,acknowledged_us,report_digest) VALUES (?,?,?)
 ON CONFLICT(seq) DO UPDATE SET acknowledged_us=excluded.acknowledged_us,report_digest=excluded.report_digest,
 diagnostic='',next_us=0,blocked=0`, seq, now, reportDigest); err != nil {
		return classify(err)
	}
	return classify(tx.Commit())
}

func (r *Receiver) ReportBacklog(ctx context.Context) (count int, oldestUS int64, err error) {
	err = r.db.QueryRowContext(ctx, `SELECT count(*),coalesce(min(e.ended_us),0)
 FROM journal_receipts j JOIN journal_execution e USING(seq) WHERE j.state='REPORT_PENDING'`).Scan(&count, &oldestUS)
	return count, oldestUS, classify(err)
}

var ErrInvalidReceipt = errors.New("Journal 原始信封或摘要无效")

func (r *Receiver) ConfirmedResults(ctx context.Context, after int64, limit int) ([]Receipt, error) {
	return r.scanControl(ctx, `state='DONE' AND seq>?`, limit, after)
}

func (r *Receiver) ReportScanBound(ctx context.Context) (int64, error) {
	var seq int64
	err := r.db.QueryRowContext(ctx, "SELECT coalesce(max(seq),0) FROM journal_receipts WHERE state='REPORT_PENDING'").Scan(&seq)
	return seq, classify(err)
}
