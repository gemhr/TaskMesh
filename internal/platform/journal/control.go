package journal

import (
	"context"
	"database/sql"
	"errors"
)

const schemaV2 = `
CREATE INDEX journal_control_scan ON journal_receipts(seq)
 WHERE state IN ('STORED','REGISTERED','AUTHORIZED');
CREATE TABLE journal_control (
 seq INTEGER PRIMARY KEY REFERENCES journal_receipts(seq),
 historical INTEGER NOT NULL DEFAULT 0 CHECK(historical IN (0,1)),
 request_id TEXT,
 launch_id TEXT,
 historical_launch_id TEXT,
 blocked_reason TEXT
) STRICT;
PRAGMA user_version=2;
`

// ScanControl returns bounded candidates, with a sequence cursor independent of RPC outcomes.
func (r *Receiver) ScanControl(ctx context.Context, epoch, after int64, limit int) ([]Receipt, error) {
	return r.scanControl(ctx, `seq>? AND (
 (state='STORED' AND epoch<=?) OR (epoch<? AND (
 state IN ('REGISTERED','AUTHORIZED') OR
 (state IN ('REPORT_PENDING','UNCERTAIN','DONE') AND EXISTS(
 SELECT 1 FROM journal_execution e JOIN journal_control c USING(seq)
 WHERE e.seq=journal_receipts.seq AND c.historical=0
 AND c.blocked_reason IS NULL)))))`, limit, after, epoch, epoch)
}

func (r *Receiver) RegisteredCandidates(ctx context.Context, epoch, after int64, limit int) ([]Receipt, error) {
	return r.scanControl(ctx, `epoch=? AND state IN ('REGISTERED','AUTHORIZED') AND seq>?
 AND NOT EXISTS(SELECT 1 FROM journal_control c WHERE c.seq=journal_receipts.seq AND c.blocked_reason IS NOT NULL) AND `+receiptJobOpen, limit, epoch, after)
}

func (r *Receiver) scanControl(ctx context.Context, filter string, limit int, args ...any) ([]Receipt, error) {
	if limit < 1 || limit > MaxBatch {
		return nil, errors.New("无效的 Journal 控制批大小")
	}
	rows, err := r.db.QueryContext(ctx, `SELECT seq,message_id,body,digest,state,stored_us FROM journal_receipts WHERE `+filter+` ORDER BY seq LIMIT ?`, append(args, limit)...)
	if err != nil {
		return nil, classify(err)
	}
	defer rows.Close()
	result := make([]Receipt, 0, limit)
	for rows.Next() {
		receipt, err := scanReceipt(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, receipt)
	}
	return result, classify(rows.Err())
}

func (r *Receiver) ApplyControl(ctx context.Context, x Receipt, state string, historical bool, request, launch string) error {
	if x.State != "STORED" && x.State != "REGISTERED" && x.State != "AUTHORIZED" {
		return errors.New("当前 Journal 状态无控制候选")
	}
	if state == "AUTHORIZED" && x.State != "REGISTERED" {
		return errors.New("启动授权要求已登记")
	}
	if !((state == "REGISTERED" && !historical && request == "" && launch == "") ||
		(state == "VOID" && request == "" && launch == "") ||
		(state == "UNCERTAIN" && request == "" && launch != "") ||
		(state == "AUTHORIZED" && !historical && request != "" && launch != "")) {
		return errors.New("无效的 Journal 控制裁决")
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return classify(err)
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, `UPDATE journal_receipts SET state=? WHERE seq=? AND message_id=? AND digest=? AND state=? AND (?<>'AUTHORIZED' OR `+receiptJobOpen+`)`,
		state, x.Seq, x.Envelope.MessageID, x.Digest, x.State, state)
	if err != nil {
		return classify(err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return errors.New("Journal 控制候选已变化")
	}
	if historical || state == "AUTHORIZED" || state == "UNCERTAIN" {
		if _, err = tx.ExecContext(ctx, `INSERT INTO journal_control(seq,historical,request_id,launch_id,historical_launch_id)
   VALUES (?,?,NULLIF(?,''),CASE WHEN ?='AUTHORIZED' THEN ? END,CASE WHEN ?='UNCERTAIN' THEN ? END)
   ON CONFLICT(seq) DO UPDATE SET historical=max(historical,excluded.historical),
   request_id=coalesce(request_id,excluded.request_id),launch_id=coalesce(launch_id,excluded.launch_id),
   historical_launch_id=coalesce(historical_launch_id,excluded.historical_launch_id)`,
			x.Seq, historical, request, state, launch, state, launch); err != nil {
			return classify(err)
		}
	}
	return classify(tx.Commit())
}

func (r *Receiver) HistoricalAck(ctx context.Context, id string) (bool, error) {
	var allowed bool
	err := r.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM journal_receipts j JOIN journal_control c USING(seq)
  WHERE j.message_id=? AND c.historical=1 AND j.state IN ('VOID','UNCERTAIN','REPORT_PENDING','DONE','STOPPED_BEFORE_START'))`, id).Scan(&allowed)
	return allowed, classify(err)
}

func (r *Receiver) StartIdentity(ctx context.Context, seq int64) (request, launch string, err error) {
	err = r.db.QueryRowContext(ctx, `SELECT request_id,launch_id FROM journal_control WHERE seq=? AND launch_id IS NOT NULL`, seq).Scan(&request, &launch)
	if errors.Is(err, sql.ErrNoRows) {
		err = nil
	}
	return request, launch, classify(err)
}

func (r *Receiver) BlockControl(ctx context.Context, x Receipt, reason string) error {
	res, err := r.db.ExecContext(ctx, `INSERT INTO journal_control(seq,blocked_reason)
	SELECT seq,? FROM journal_receipts WHERE seq=? AND message_id=? AND state=? AND digest=?
	ON CONFLICT(seq) DO UPDATE SET blocked_reason=excluded.blocked_reason`, reason, x.Seq, x.Envelope.MessageID, x.State, x.Digest)
	if err != nil {
		return classify(err)
	}
	n, err := res.RowsAffected()
	if err == nil && n != 1 {
		return errors.New("Journal 控制候选已变化")
	}
	return err
}
