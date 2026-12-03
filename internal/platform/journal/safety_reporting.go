package journal

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
)

const schemaV6 = `
CREATE TABLE journal_safety_reporting (
 seq INTEGER PRIMARY KEY REFERENCES journal_safety_evidence(seq),
 failures INTEGER NOT NULL DEFAULT 0,
 next_us INTEGER NOT NULL DEFAULT 0,
 diagnostic TEXT NOT NULL DEFAULT '',
 blocked INTEGER NOT NULL DEFAULT 0 CHECK(blocked IN (0,1)),
 acknowledged_us INTEGER,
 decision TEXT CHECK(decision IS NULL OR decision IN ('SAFE','RESOURCE_PENDING')),
 receipt_digest BLOB CHECK(receipt_digest IS NULL OR length(receipt_digest)=32)
) STRICT;
PRAGMA user_version=6;
`

func (r *Receiver) DueSafetyEvidence(ctx context.Context, after, through, now int64, limit int) ([]ReportCandidate, error) {
	if limit < 1 || limit > MaxBatch {
		return nil, errors.New("无效安全证据回传分页大小")
	}
	rows, err := r.db.QueryContext(ctx, `SELECT e.seq,COALESCE(p.failures,0) FROM journal_safety_evidence e
 LEFT JOIN journal_safety_reporting p USING(seq) WHERE e.seq>? AND e.seq<=? AND p.acknowledged_us IS NULL
 AND COALESCE(p.blocked,0)=0 AND COALESCE(p.next_us,0)<=? ORDER BY e.seq LIMIT ?`, after, through, now, limit)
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

func (r *Receiver) SafetyEvidenceForReport(ctx context.Context, seq int64) (PendingSafetyEvidence, error) {
	e := PendingSafetyEvidence{Seq: seq}
	err := r.db.QueryRowContext(ctx, `SELECT e.evidence_id,e.body,e.digest FROM journal_safety_evidence e
 LEFT JOIN journal_safety_reporting p USING(seq) WHERE e.seq=? AND p.acknowledged_us IS NULL AND COALESCE(p.blocked,0)=0`, seq).
		Scan(&e.ID, &e.Body, &e.Digest)
	if err != nil {
		return e, classify(err)
	}
	sum := sha256.Sum256(e.Body)
	if !bytes.Equal(sum[:], e.Digest) {
		return e, ErrStopConflict
	}
	return e, nil
}

func (r *Receiver) SafetyBacklog(ctx context.Context) (count int, err error) {
	err = r.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM journal_safety_evidence e LEFT JOIN journal_safety_reporting p USING(seq)
 WHERE p.acknowledged_us IS NULL`).Scan(&count)
	return count, classify(err)
}

func (r *Receiver) DeferSafetyEvidence(ctx context.Context, seq, next int64, diagnostic string, blocked bool) error {
	_, err := r.db.ExecContext(ctx, `INSERT INTO journal_safety_reporting(seq,failures,next_us,diagnostic,blocked)
 VALUES(?,1,?,?,?) ON CONFLICT(seq) DO UPDATE SET failures=min(failures+1,2147483647),
 next_us=excluded.next_us,diagnostic=excluded.diagnostic,blocked=excluded.blocked
 WHERE acknowledged_us IS NULL AND blocked=0`, seq, next, diagnostic, blocked)
	return classify(err)
}

// ConfirmSafetyEvidence 只接受匹配原证据 ID 和摘要的权威中心回执。
func (r *Receiver) ConfirmSafetyEvidence(ctx context.Context, seq int64, id string, digest []byte, decision string, now int64) error {
	if (decision != "SAFE" && decision != "RESOURCE_PENDING") || len(digest) != sha256.Size || now <= 0 {
		return ErrStopConflict
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return classify(err)
	}
	defer tx.Rollback()
	var old sql.NullString
	var oldDigest []byte
	err = tx.QueryRowContext(ctx, `SELECT p.decision,p.receipt_digest FROM journal_safety_evidence e
 LEFT JOIN journal_safety_reporting p USING(seq) WHERE e.seq=? AND e.evidence_id=? AND e.digest=?`, seq, id, digest).Scan(&old, &oldDigest)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrStopConflict
	}
	if err != nil {
		return classify(err)
	}
	if old.Valid {
		if old.String != decision || !bytes.Equal(oldDigest, digest) {
			return ErrStopConflict
		}
		return nil
	}
	res, err := tx.ExecContext(ctx, `INSERT INTO journal_safety_reporting(seq,acknowledged_us,decision,receipt_digest)
 VALUES(?,?,?,?) ON CONFLICT(seq) DO UPDATE SET acknowledged_us=excluded.acknowledged_us,decision=excluded.decision,
 receipt_digest=excluded.receipt_digest,blocked=0,diagnostic='',next_us=0 WHERE acknowledged_us IS NULL`, seq, now, decision, digest)
	if err = executionChanged(res, err); err != nil {
		return err
	}
	return classify(tx.Commit())
}
