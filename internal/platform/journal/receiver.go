package journal

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/gemhr/TaskMesh/internal/controller/generation"
	"modernc.org/sqlite"
)

const (
	MaxBatch     = 128
	MaxBodyBytes = 64 << 10
)

var executorIDPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)

var (
	ErrIdentity      = errors.New("Journal 属于另一 Executor")
	ErrBusy          = errors.New("SQLite Journal 写锁繁忙")
	ErrCommitUnknown = errors.New("SQLite 收件提交未获证实")
)

type Config struct {
	Path, ExecutorID string
	BusyTimeout      time.Duration
}

type Receiver struct {
	db                         *sql.DB
	executorID, volumeID, path string
}

const schemaV1 = `
CREATE TABLE journal_identity (
 singleton INTEGER PRIMARY KEY CHECK(singleton=1),
 executor_id TEXT NOT NULL,
 volume_id TEXT NOT NULL
) STRICT;
CREATE TABLE journal_receipts (
 seq INTEGER PRIMARY KEY,
 message_id TEXT NOT NULL UNIQUE,
 epoch INTEGER NOT NULL CHECK(epoch>0),
 state TEXT NOT NULL,
 body BLOB NOT NULL,
 digest BLOB NOT NULL CHECK(length(digest)=32),
 stored_us INTEGER NOT NULL
) STRICT;
CREATE INDEX journal_pending ON journal_receipts(epoch,state,seq);
CREATE TABLE journal_conflicts (
 message_id TEXT PRIMARY KEY REFERENCES journal_receipts(message_id),
 incoming_digest BLOB NOT NULL CHECK(length(incoming_digest)=32),
 detected_us INTEGER NOT NULL
) STRICT;
`

func OpenReceiver(ctx context.Context, cfg Config) (*Receiver, error) {
	if !executorIDPattern.MatchString(cfg.ExecutorID) || cfg.Path == "" || cfg.BusyTimeout < 0 || cfg.BusyTimeout > time.Minute {
		return nil, errors.New("无效的 Journal 配置")
	}
	if cfg.BusyTimeout == 0 {
		cfg.BusyTimeout = 3 * time.Second
	}
	if cfg.BusyTimeout < time.Millisecond {
		return nil, errors.New("Journal busy timeout 小于 1ms")
	}
	db, err := openDB(ctx, cfg.Path, int(cfg.BusyTimeout.Milliseconds()))
	if err != nil {
		return nil, classify(err)
	}
	r := &Receiver{db: db, executorID: cfg.ExecutorID, path: cfg.Path}
	if err = r.migrate(ctx); err != nil {
		db.Close()
		return nil, classify(err)
	}
	return r, nil
}

func (r *Receiver) migrate(ctx context.Context) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var version int
	if err = tx.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
		return err
	}
	if version > 6 || version < 0 {
		return fmt.Errorf("不支持的 Journal schema 版本 %d", version)
	}
	if version == 0 {
		if _, err = tx.ExecContext(ctx, schemaV1); err != nil {
			return err
		}
		var random [16]byte
		if _, err = rand.Read(random[:]); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, "INSERT INTO journal_identity VALUES (1,?,?)", r.executorID, hex.EncodeToString(random[:])); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, "PRAGMA user_version=1"); err != nil {
			return err
		}
	}
	if version < 2 {
		if _, err = tx.ExecContext(ctx, schemaV2); err != nil {
			return err
		}
	}
	if version < 3 {
		if _, err = tx.ExecContext(ctx, schemaV3); err != nil {
			return err
		}
	}
	if version < 4 {
		if _, err = tx.ExecContext(ctx, schemaV4); err != nil {
			return err
		}
	}
	if version < 5 {
		if _, err = tx.ExecContext(ctx, schemaV5); err != nil {
			return err
		}
	}
	if version < 6 {
		if _, err = tx.ExecContext(ctx, schemaV6); err != nil {
			return err
		}
	}
	var owner string
	if err = tx.QueryRowContext(ctx, "SELECT executor_id,volume_id FROM journal_identity WHERE singleton=1").Scan(&owner, &r.volumeID); err != nil {
		return err
	}
	if owner != r.executorID {
		return ErrIdentity
	}
	return tx.Commit()
}

func (r *Receiver) Close() error                                      { return r.db.Close() }
func (r *Receiver) VolumeID() string                                  { return r.volumeID }
func (r *Receiver) Settings(ctx context.Context) (string, int, error) { return Settings(ctx, r.db) }

type Input struct {
	MessageID string
	Body      []byte
}

type Status string

const (
	Stored         Status = "STORED"
	Duplicate      Status = "DUPLICATE"
	Conflict       Status = "CONFLICT"
	Invalid        Status = "INVALID"
	NeedsReconcile Status = "NEEDS_RECONCILE"
	FutureEpoch    Status = "FUTURE_EPOCH"
)

type Result struct {
	MessageID string
	Status    Status
	Reason    string
}

// AckEligible 只代表已确认提交且匹配调用方当前会话的收件。
func (r Result) AckEligible() bool { return r.Status == Stored || r.Status == Duplicate }

// Persisted 区分已存储等待中心核对的历史会话与未写入的输入。
func (r Result) Persisted() bool { return r.AckEligible() || r.Status == NeedsReconcile }

type BatchStats struct {
	SQL, Transactions int
	CommitTime        time.Duration
}

func (r *Receiver) Receive(ctx context.Context, epoch int64, in Input) (Result, error) {
	out, _, err := r.ReceiveBatch(ctx, epoch, []Input{in})
	if err != nil {
		return Result{}, err
	}
	return out[0], nil
}

// ReceiveBatch 只在 COMMIT 确认后公布裁决。无效输入不参与写入，有效子集共用一个事务。
func (r *Receiver) ReceiveBatch(ctx context.Context, epoch int64, in []Input) ([]Result, BatchStats, error) {
	var stats BatchStats
	if epoch <= 0 || len(in) == 0 || len(in) > MaxBatch {
		return nil, stats, errors.New("无效的收件会话或批次大小")
	}
	if err := ctx.Err(); err != nil {
		return nil, stats, err
	}
	out := make([]Result, len(in))
	envelopes := make([]generation.Envelope, len(in))
	count := 0
	for i, m := range in {
		out[i].MessageID = m.MessageID
		e, err := decode(m)
		if err != nil || e.ExecutorID != r.executorID {
			out[i].Status = Invalid
			if err != nil {
				out[i].Reason = err.Error()
			} else {
				out[i].Reason = "target_executor"
			}
			continue
		}
		envelopes[i] = e
		count++
	}
	if count == 0 {
		return out, stats, nil
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, stats, classify(err)
	}
	stats.Transactions++
	defer tx.Rollback()
	for i, e := range envelopes {
		if out[i].Status == Invalid {
			continue
		}
		status, err := storeReceipt(ctx, tx, epoch, e, in[i].Body, &stats)
		if err != nil {
			return nil, stats, classify(err)
		}
		out[i].Status = status
	}
	start := time.Now()
	err = tx.Commit()
	stats.CommitTime = time.Since(start)
	if err != nil {
		return nil, stats, errors.Join(ErrCommitUnknown, classify(err))
	}
	return out, stats, nil
}

func storeReceipt(ctx context.Context, tx *sql.Tx, epoch int64, e generation.Envelope, body []byte, stats *BatchStats) (Status, error) {
	digest := sha256.Sum256(body)
	now := time.Now().UTC().UnixMicro()
	if e.Epoch <= epoch {
		stats.SQL++
		res, err := tx.ExecContext(ctx, `INSERT INTO journal_receipts(message_id,epoch,state,body,digest,stored_us)
 VALUES (?,?,'STORED',?,?,?) ON CONFLICT(message_id) DO NOTHING`, e.MessageID, e.Epoch, body, digest[:], now)
		if err != nil {
			return "", err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return "", err
		}
		if n == 1 {
			if e.Epoch < epoch {
				return NeedsReconcile, nil
			}
			return Stored, nil
		}
	}
	stats.SQL++
	var savedHash, savedBody []byte
	var savedEpoch int64
	err := tx.QueryRowContext(ctx, "SELECT epoch,digest,body FROM journal_receipts WHERE message_id=?", e.MessageID).Scan(&savedEpoch, &savedHash, &savedBody)
	if e.Epoch > epoch && errors.Is(err, sql.ErrNoRows) {
		return FutureEpoch, nil
	}
	if err != nil {
		return "", err
	}
	if savedEpoch != e.Epoch || !bytes.Equal(savedHash, digest[:]) || !bytes.Equal(savedBody, body) {
		stats.SQL++
		_, err = tx.ExecContext(ctx, `INSERT INTO journal_conflicts VALUES (?,?,?) ON CONFLICT(message_id) DO NOTHING`, e.MessageID, digest[:], now)
		return Conflict, err
	}
	if e.Epoch < epoch {
		return NeedsReconcile, nil
	}
	if e.Epoch > epoch {
		return FutureEpoch, nil
	}
	return Duplicate, nil
}

func classify(err error) error {
	var sqliteErr *sqlite.Error
	if errors.As(err, &sqliteErr) {
		switch sqliteErr.Code() & 0xff {
		case 5, 6:
			return errors.Join(ErrBusy, err)
		}
	}
	return err
}

// decode 校验正式 v1 EXECUTE 的全部必需字段。只接受正式 Stage4 独立任务信封。
func decode(in Input) (generation.Envelope, error) {
	var e generation.Envelope
	if len(in.Body) == 0 || len(in.Body) > MaxBodyBytes || !utf8.Valid(in.Body) {
		return e, errors.New("body_encoding_or_size")
	}
	dec := json.NewDecoder(bytes.NewReader(in.Body))
	tok, err := dec.Token()
	if err != nil || tok != json.Delim('{') {
		return e, errors.New("body_json")
	}
	seen := map[string]bool{}
	for dec.More() {
		tok, err = dec.Token()
		if err != nil {
			return e, errors.New("body_field")
		}
		key, ok := tok.(string)
		if !ok || seen[key] {
			return e, errors.New("duplicate_field")
		}
		seen[key] = true
		var raw json.RawMessage
		if err = dec.Decode(&raw); err != nil || bytes.Equal(raw, []byte("null")) {
			return e, errors.New("body_field")
		}
	}
	if _, err = dec.Token(); err != nil {
		return e, errors.New("body_json")
	}
	if _, err = dec.Token(); err != io.EOF {
		return e, errors.New("trailing_json")
	}
	for _, key := range []string{"protocol_version", "command_kind", "message_id", "execution_unit_id", "attempt_id", "executor_id", "executor_session_epoch", "manifest_id", "manifest_digest", "plan_key"} {
		if !seen[key] {
			return e, errors.New("required_fields")
		}
	}
	resourceFields := seen["resource_id"] && seen["resource_fencing_token"]
	expected := 10
	if resourceFields {
		expected += 2
	}
	if resourceFields && seen["case_count"] {
		expected++
	}
	if len(seen) != expected {
		return e, errors.New("required_fields")
	}
	if err = json.Unmarshal(in.Body, &e); err != nil {
		return e, errors.New("field_type")
	}
	if resourceFields && (e.ResourceID <= 0 || e.ResourceToken <= 0 || (seen["case_count"] && (e.CaseCount < 1 || e.CaseCount > 100))) {
		return e, errors.New("invalid_resource_binding")
	}
	if e.Version != 1 || e.Kind != "EXECUTE" {
		return e, errors.New("protocol_or_kind")
	}
	if e.MessageID != in.MessageID || e.MessageID != "execute-"+strconv.FormatInt(e.AttemptID, 10) || e.AttemptID <= 0 || e.UnitID <= 0 || e.ManifestID <= 0 || e.Epoch <= 0 || e.PlanKey < 0 || !executorIDPattern.MatchString(e.ExecutorID) {
		return e, errors.New("invalid_binding")
	}
	if digest, err := hex.DecodeString(e.Digest); err != nil || len(digest) != 32 {
		return e, errors.New("manifest_digest")
	}
	return e, nil
}

type Receipt struct {
	Seq      int64
	Envelope generation.Envelope
	Body     []byte
	Digest   []byte
	State    string
	StoredAt time.Time
}

type rowScanner interface{ Scan(...any) error }

func scanReceipt(row rowScanner) (Receipt, error) {
	var x Receipt
	var id string
	var micros int64
	err := row.Scan(&x.Seq, &id, &x.Body, &x.Digest, &x.State, &micros)
	if err != nil {
		return x, classify(err)
	}
	x.StoredAt = time.UnixMicro(micros).UTC()
	x.Envelope, err = decode(Input{MessageID: id, Body: x.Body})
	if err != nil {
		return Receipt{}, errors.Join(ErrInvalidReceipt, err)
	}
	sum := sha256.Sum256(x.Body)
	if !bytes.Equal(x.Digest, sum[:]) {
		return Receipt{}, ErrInvalidReceipt
	}
	return x, nil
}

func (r *Receiver) Lookup(ctx context.Context, id string) (Receipt, error) {
	return scanReceipt(r.db.QueryRowContext(ctx, "SELECT seq,message_id,body,digest,state,stored_us FROM journal_receipts WHERE message_id=?", id))
}

// Pending 仅扫描指定 epoch 的 STORED。查询结果只供中心登记和核对。
func (r *Receiver) Pending(ctx context.Context, epoch, after int64, limit int) ([]Receipt, error) {
	if epoch <= 0 || after < 0 || limit < 1 || limit > MaxBatch {
		return nil, errors.New("无效的收件扫描范围")
	}
	rows, err := r.db.QueryContext(ctx, `SELECT seq,message_id,body,digest,state,stored_us FROM journal_receipts
 WHERE epoch=? AND state='STORED' AND seq>? ORDER BY seq LIMIT ?`, epoch, after, limit)
	if err != nil {
		return nil, classify(err)
	}
	defer rows.Close()
	out := make([]Receipt, 0, limit)
	for rows.Next() {
		x, err := scanReceipt(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, x)
	}
	return out, classify(rows.Err())
}
func (r *Receiver) ExecutorID() string { return r.executorID }
func (r *Receiver) Path() string       { return r.path }
