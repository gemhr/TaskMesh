package journal

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"github.com/gemhr/TaskMesh/internal/platform/result"
)

const schemaV5 = `
ALTER TABLE journal_execution ADD COLUMN start_suppressed INTEGER NOT NULL DEFAULT 0 CHECK(start_suppressed IN (0,1));
CREATE INDEX journal_receipt_attempt ON journal_receipts(json_extract(CAST(body AS TEXT),'$.attempt_id'));
CREATE TABLE journal_job_stops (
 job_id INTEGER PRIMARY KEY,
 request_id TEXT NOT NULL, version INTEGER NOT NULL, source TEXT NOT NULL,
 reason TEXT NOT NULL, accepted_at TEXT NOT NULL, sealed_us INTEGER NOT NULL
) STRICT;
CREATE TABLE journal_stop_targets (
 attempt_id INTEGER PRIMARY KEY, job_id INTEGER NOT NULL REFERENCES journal_job_stops(job_id),
 unit_id INTEGER NOT NULL, original_epoch INTEGER NOT NULL, original_instance TEXT NOT NULL, launch_id TEXT NOT NULL
) STRICT;
CREATE TABLE journal_safety_evidence (
 seq INTEGER PRIMARY KEY REFERENCES journal_receipts(seq),
 evidence_id TEXT NOT NULL UNIQUE, body BLOB NOT NULL, digest BLOB NOT NULL CHECK(length(digest)=32),
 state TEXT NOT NULL DEFAULT 'PENDING' CHECK(state='PENDING')
) STRICT;
PRAGMA user_version=5;
`

var (
	ErrJobStopped   = errors.New("Job 的本地启动门已封闭")
	ErrStopConflict = errors.New("停止身份与持久事实冲突")
)

const receiptJobOpen = `NOT EXISTS(SELECT 1 FROM journal_job_stops s WHERE s.job_id=json_extract(CAST(journal_receipts.body AS TEXT),'$.manifest_id'))`

type StopIntent struct {
	JobID, UnitID, AttemptID, Epoch, Version              int64
	Instance, Launch, Request, Source, Reason, AcceptedAt string
}

type SafetyStop = result.SafetyStop
type ProcessObservation = result.ProcessObservation
type SafetyEvidence = result.SafetyEvidence

type PendingSafetyEvidence struct {
	Seq          int64
	ID           string
	Body, Digest []byte
}

func (r *Receiver) JobStopped(ctx context.Context, job int64) (bool, error) {
	var stopped bool
	err := r.db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM journal_job_stops WHERE job_id=?)", job).Scan(&stopped)
	return stopped, classify(err)
}

// ApplyStop 在调用方的 Job 启动门内提交。停止事实与适用的未启动证据使用同一事务。
func (r *Receiver) ApplyStop(ctx context.Context, s StopIntent, now int64) error {
	if s.JobID < 1 || s.UnitID < 1 || s.AttemptID < 1 || s.Epoch < 1 || s.Version < 1 ||
		s.Instance == "" || s.Request == "" || s.AcceptedAt == "" || now < 1 ||
		(s.Source != "OPERATOR" && s.Source != "PLANNER") {
		return ErrStopConflict
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return classify(err)
	}
	defer tx.Rollback()
	n, err := tx.ExecContext(ctx, `INSERT INTO journal_job_stops(job_id,request_id,version,source,reason,accepted_at,sealed_us) VALUES(?,?,?,?,?,?,?)
 ON CONFLICT(job_id) DO NOTHING`, s.JobID, s.Request, s.Version, s.Source, s.Reason, s.AcceptedAt, now)
	if err != nil {
		return classify(err)
	}
	changed, err := n.RowsAffected()
	if err != nil {
		return classify(err)
	}
	if changed == 0 {
		var same bool
		err = tx.QueryRowContext(ctx, `SELECT request_id=? AND version=? AND source=? AND reason=? AND accepted_at=? FROM journal_job_stops WHERE job_id=?`, s.Request, s.Version, s.Source, s.Reason, s.AcceptedAt, s.JobID).Scan(&same)
		if err != nil {
			return classify(err)
		}
		if !same {
			return ErrStopConflict
		}
	}
	n, err = tx.ExecContext(ctx, `INSERT INTO journal_stop_targets VALUES(?,?,?,?,?,?) ON CONFLICT(attempt_id) DO NOTHING`,
		s.AttemptID, s.JobID, s.UnitID, s.Epoch, s.Instance, s.Launch)
	if err != nil {
		return classify(err)
	}
	changed, err = n.RowsAffected()
	if err != nil {
		return classify(err)
	}
	if changed == 0 {
		var same bool
		err = tx.QueryRowContext(ctx, `SELECT job_id=? AND unit_id=? AND original_epoch=? AND original_instance=? AND launch_id=? FROM journal_stop_targets WHERE attempt_id=?`,
			s.JobID, s.UnitID, s.Epoch, s.Instance, s.Launch, s.AttemptID).Scan(&same)
		if err != nil {
			return classify(err)
		}
		if !same {
			return ErrStopConflict
		}
	}
	if s.Launch != "" {
		err = r.neverStarted(ctx, tx, s.AttemptID)
		if err != nil {
			return err
		}
	}
	return classify(tx.Commit())
}

// RecordSuppressedStart 仅由仍持有该 launch 的执行 Worker 调用，且其 Start 调用未发生。
// 崩溃恢复不使用此入口。恢复看到 LAUNCH_INTENT 时仍按 UNCERTAIN 处理。
func (r *Receiver) RecordSuppressedStart(ctx context.Context, x Receipt) (bool, error) {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return false, classify(err)
	}
	defer tx.Rollback()
	if err = executionChanged(tx.ExecContext(ctx, `UPDATE journal_execution SET start_suppressed=1,stop_reason=coalesce(stop_reason,'stopped before OS Start')
 WHERE seq=? AND pid IS NULL AND started_us IS NULL AND EXISTS(SELECT 1 FROM journal_receipts j WHERE j.seq=? AND j.state='LAUNCH_INTENT')`, x.Seq, x.Seq)); err != nil {
		return false, err
	}
	if err = r.neverStarted(ctx, tx, x.Envelope.AttemptID); err != nil {
		return false, err
	}
	return true, classify(tx.Commit())
}

func (r *Receiver) neverStarted(ctx context.Context, tx *sql.Tx, attempt int64) error {
	var seq int64
	var e SafetyEvidence
	var stop SafetyStop
	err := tx.QueryRowContext(ctx, `SELECT j.seq,t.job_id,t.unit_id,t.attempt_id,t.original_epoch,t.original_instance,t.launch_id,
 s.request_id,s.version,s.source FROM journal_stop_targets t JOIN journal_job_stops s USING(job_id)
 JOIN journal_receipts j INDEXED BY journal_receipt_attempt ON json_extract(CAST(j.body AS TEXT),'$.attempt_id')=?
 LEFT JOIN journal_control c USING(seq) LEFT JOIN journal_execution x USING(seq)
 WHERE t.attempt_id=? AND t.launch_id<>'' AND j.epoch=t.original_epoch
 AND json_extract(CAST(j.body AS TEXT),'$.manifest_id')=t.job_id
 AND json_extract(CAST(j.body AS TEXT),'$.execution_unit_id')=t.unit_id
 AND (c.launch_id IS NULL OR c.launch_id=t.launch_id)
 AND (c.historical_launch_id IS NULL OR c.historical_launch_id=t.launch_id)
 AND ((x.seq IS NULL AND j.state IN ('STORED','REGISTERED','AUTHORIZED','UNCERTAIN'))
 OR (j.state='LAUNCH_INTENT' AND x.start_suppressed=1 AND x.pid IS NULL AND x.started_us IS NULL AND x.launch_id=t.launch_id))`,
		attempt, attempt).Scan(&seq, &e.JobID, &e.UnitID, &e.AttemptID, &e.OriginalEpoch, &e.OriginalInstance, &e.LaunchID, &stop.RequestID, &stop.Version, &stop.Source)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return classify(err)
	}
	e.Kind, e.Scope, e.Stop = "NEVER_STARTED", "LOCAL_LAUNCH_GATE", &stop
	if err = r.putSafetyEvidence(ctx, tx, seq, e); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE journal_receipts SET state='STOPPED_BEFORE_START' WHERE seq=?`, seq); err != nil {
		return classify(err)
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO journal_control(seq,historical,historical_launch_id) VALUES(?,1,?)
 ON CONFLICT(seq) DO UPDATE SET historical=1,historical_launch_id=excluded.historical_launch_id`, seq, e.LaunchID)
	return classify(err)
}

func (r *Receiver) putSafetyEvidence(ctx context.Context, tx *sql.Tx, seq int64, e SafetyEvidence) error {
	e.Version, e.GateClosed, e.ExecutorID, e.VolumeID = 1, true, r.executorID, r.volumeID
	body, err := json.Marshal(e)
	if err != nil {
		return err
	}

	id := e.ID()
	digest := sha256.Sum256(body)
	res, err := tx.ExecContext(ctx, `INSERT INTO journal_safety_evidence(seq,evidence_id,body,digest) VALUES(?,?,?,?) ON CONFLICT(seq) DO NOTHING`, seq, id, body, digest[:])
	if err != nil {
		return classify(err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return classify(err)
	}
	if n == 0 {
		var old string
		var sum []byte
		err = tx.QueryRowContext(ctx, "SELECT evidence_id,digest FROM journal_safety_evidence WHERE seq=?", seq).Scan(&old, &sum)
		if err != nil {
			return classify(err)
		}
		if old != id || !bytes.Equal(sum, digest[:]) {
			return ErrStopConflict
		}
	}
	return nil
}

// SafetyEvidenceBound 固定单轮高水位，WP3 的正式提交方可以从 0 开始逐页读取。
func (r *Receiver) SafetyEvidenceBound(ctx context.Context) (int64, error) {
	var high int64
	err := r.db.QueryRowContext(ctx, "SELECT coalesce(max(e.seq),0) FROM journal_safety_evidence e LEFT JOIN journal_safety_reporting p USING(seq) WHERE p.acknowledged_us IS NULL AND COALESCE(p.blocked,0)=0").Scan(&high)
	return high, classify(err)
}

func (r *Receiver) PendingSafetyEvidence(ctx context.Context, after, through int64, limit int) ([]PendingSafetyEvidence, error) {
	if after < 0 || through < 0 || limit < 1 || limit > MaxBatch {
		return nil, errors.New("无效的安全证据扫描范围")
	}
	rows, err := r.db.QueryContext(ctx, `SELECT e.seq,e.evidence_id,e.body,e.digest FROM journal_safety_evidence e LEFT JOIN journal_safety_reporting p USING(seq)
 WHERE e.seq>? AND e.seq<=? AND p.acknowledged_us IS NULL AND COALESCE(p.blocked,0)=0 ORDER BY e.seq LIMIT ?`, after, through, limit)
	if err != nil {
		return nil, classify(err)
	}
	defer rows.Close()
	var evidence []PendingSafetyEvidence
	for rows.Next() {
		var e PendingSafetyEvidence
		if err = rows.Scan(&e.Seq, &e.ID, &e.Body, &e.Digest); err != nil {
			return nil, classify(err)
		}
		sum := sha256.Sum256(e.Body)
		if !bytes.Equal(sum[:], e.Digest) {
			return nil, ErrStopConflict
		}
		evidence = append(evidence, e)
	}
	return evidence, classify(rows.Err())
}

func (r *Receiver) recordOSObservation(ctx context.Context, tx *sql.Tx, seq int64, launch string, observed ProcessObservation) error {
	var e SafetyEvidence
	var request, source sql.NullString
	var version sql.NullInt64
	err := tx.QueryRowContext(ctx, `SELECT json_extract(CAST(j.body AS TEXT),'$.manifest_id'),
 json_extract(CAST(j.body AS TEXT),'$.execution_unit_id'),json_extract(CAST(j.body AS TEXT),'$.attempt_id'),
 j.epoch,x.session_instance,s.request_id,s.version,s.source
 FROM journal_receipts j JOIN journal_execution x USING(seq)
 LEFT JOIN journal_job_stops s ON s.job_id=json_extract(CAST(j.body AS TEXT),'$.manifest_id')
 WHERE j.seq=? AND x.launch_id=? AND x.pid=? AND x.started_us IS NOT NULL AND x.stop_reason IS NOT NULL
 AND x.started_us<=? AND x.start_suppressed=0`, seq, launch, observed.PID, observed.ObservedUS).
		Scan(&e.JobID, &e.UnitID, &e.AttemptID, &e.OriginalEpoch, &e.OriginalInstance, &request, &version, &source)
	if err != nil {
		return classify(err)
	}
	e.Kind, e.Scope, e.LaunchID, e.Observation = "LINUX_GROUP_EXITED", "MANAGED_LINUX_PROCESS_GROUP", launch, &observed
	if request.Valid {
		e.Stop = &SafetyStop{RequestID: request.String, Version: version.Int64, Source: source.String}
	}
	return r.putSafetyEvidence(ctx, tx, seq, e)
}

func (r *Receiver) recordPreStartFailure(ctx context.Context, tx *sql.Tx, seq int64, launch string) error {
	var e SafetyEvidence
	err := tx.QueryRowContext(ctx, `SELECT json_extract(CAST(j.body AS TEXT),'$.manifest_id'),
 json_extract(CAST(j.body AS TEXT),'$.execution_unit_id'),json_extract(CAST(j.body AS TEXT),'$.attempt_id'),
 j.epoch,x.session_instance FROM journal_receipts j JOIN journal_execution x USING(seq)
 WHERE j.seq=? AND x.launch_id=? AND x.pid IS NULL AND x.started_us IS NULL AND x.stop_reason IS NOT NULL`, seq, launch).
		Scan(&e.JobID, &e.UnitID, &e.AttemptID, &e.OriginalEpoch, &e.OriginalInstance)
	if err != nil {
		return classify(err)
	}
	e.Kind, e.Scope, e.LaunchID = result.NeverStarted, "LOCAL_LAUNCH_GATE", launch
	return r.putSafetyEvidence(ctx, tx, seq, e)
}
