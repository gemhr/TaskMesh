package outbox

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/gemhr/TaskMesh/internal/platform/mysql/mysqlquery"
	driver "github.com/go-sql-driver/mysql"
)

const (
	MaxBatch = 500
	MaxLease = 30 * time.Minute
)

type Store struct {
	db           *sql.DB
	resourceOnly bool
}

func New(db *sql.DB) *Store { return &Store{db: db} }

// NewResourceStore 为 Controller 的模型 B Worker 保留独立任务现有派发入口。
func NewResourceStore(db *sql.DB) *Store { return &Store{db: db, resourceOnly: true} }

type Ownership struct {
	MessageID  string
	Owner      string
	Generation int64
}

type Claim struct {
	Ownership
	AttemptID, UnitID, ExecutorEpoch, ManifestID int64
	ExecutorID, ManifestDigest                   string
	PlanKey                                      int
	Envelope                                     json.RawMessage
	LeaseUntil                                   time.Time
}

type ClaimStats struct {
	SQL, Transactions, Commits, Retries, Candidates int
	ScanTime, TxTime, CommitTime, AuditTime         time.Duration
}

// ErrCommitUnknown 表示禁止将此调用结果用于发布。接管交给到期扫描。
var ErrCommitUnknown = errors.New("Outbox 提交结果未知")

// ClaimBatch 在持有父记录锁并重新检查资格后认领。仅返回确认提交的认领。
func (s *Store) ClaimBatch(ctx context.Context, owner string, limit int, lease time.Duration) ([]Claim, ClaimStats, error) {
	var stats ClaimStats
	if len(owner) == 0 || len(owner) > 128 || limit < 1 || limit > MaxBatch || lease < time.Microsecond || lease > MaxLease {
		return nil, stats, errors.New("Outbox 认领参数无效")
	}
	for {
		claims, err := s.claim(ctx, owner, limit, lease, &stats)
		if !retry(ctx, stats.Retries, err) {
			return claims, stats, err
		}
		stats.Retries++
	}
}

func (s *Store) claim(ctx context.Context, owner string, limit int, lease time.Duration, stats *ClaimStats) ([]Claim, error) {
	stats.SQL++
	scanStart := time.Now()
	scan := mysqlquery.New(s.db)
	var candidates []mysqlquery.ScanDueOutboxRow
	var err error
	if s.resourceOnly {
		var rows []mysqlquery.ScanDueResourceOutboxRow
		rows, err = scan.ScanDueResourceOutbox(ctx, int32(limit))
		for _, row := range rows {
			candidates = append(candidates, mysqlquery.ScanDueOutboxRow(row))
		}
	} else {
		candidates, err = scan.ScanDueOutbox(ctx, int32(limit))
	}
	stats.ScanTime += time.Since(scanStart)
	if err != nil || len(candidates) == 0 {
		return nil, err
	}
	stats.Candidates += len(candidates)
	txStart := time.Now()
	defer func() { stats.TxTime += time.Since(txStart) }()
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return nil, err
	}
	stats.Transactions++
	defer tx.Rollback()
	q := mysqlquery.New(tx)
	if err = lockParents(ctx, q, candidates, stats); err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(candidates))
	for _, row := range candidates {
		ids = append(ids, row.MessageID)
	}
	stats.SQL++
	rows, err := q.LockDueOutbox(ctx, ids)
	if err != nil || len(rows) == 0 {
		return nil, err
	}
	stats.SQL++
	raw, err := q.OutboxLeaseDeadline(ctx, int32(lease.Microseconds()))
	if err != nil {
		return nil, err
	}
	deadline, err := time.Parse("2006-01-02 15:04:05", fmt.Sprintf("%s", raw))
	if err != nil {
		return nil, err
	}
	ids = ids[:0]
	out := make([]Claim, 0, len(rows))
	for _, row := range rows {
		ids = append(ids, row.MessageID)
		out = append(out, Claim{
			Ownership: Ownership{row.MessageID, owner, row.ClaimGeneration + 1},
			AttemptID: row.AttemptID, UnitID: row.UnitID, ExecutorID: row.ExecutorID,
			ExecutorEpoch: row.ExecutorSessionEpoch, ManifestID: row.ManifestID, ManifestDigest: row.ManifestDigest,
			PlanKey: int(row.PlanKey), Envelope: row.Envelope, LeaseUntil: deadline,
		})
	}
	stats.SQL++
	affected, err := q.MarkOutboxClaimed(ctx, mysqlquery.MarkOutboxClaimedParams{Owner: sql.NullString{String: owner, Valid: true}, LeaseDeadline: sql.NullTime{Time: deadline, Valid: true}, Ids: ids})
	if err != nil {
		return nil, err
	}
	if affected != int64(len(rows)) {
		return nil, fmt.Errorf("Outbox 认领行数 %d，预期 %d", affected, len(rows))
	}
	commitStart := time.Now()
	err = tx.Commit()
	stats.CommitTime += time.Since(commitStart)
	if err != nil {
		return nil, errors.Join(ErrCommitUnknown, err)
	}
	stats.Commits++
	return out, nil
}

// 锁顺序与 T3/T4/T7 及停止事务一致。读快照只用于事务之外挑候选。
func lockParents(ctx context.Context, q *mysqlquery.Queries, candidates []mysqlquery.ScanDueOutboxRow, stats *ClaimStats) error {
	jobs := make([]int64, 0, len(candidates))
	units := make([]int64, 0, len(candidates))
	nodes := make([]string, 0, len(candidates))
	attempts := make([]int64, 0, len(candidates))
	for _, row := range candidates {
		jobs = append(jobs, row.JobID)
		units = append(units, row.UnitID)
		nodes = append(nodes, row.NodeID)
		attempts = append(attempts, row.AttemptID)
	}
	stats.SQL++
	if _, err := q.LockOutboxJobs(ctx, sortedUnique(jobs)); err != nil {
		return err
	}
	stats.SQL++
	if _, err := q.LockOutboxUnits(ctx, sortedUnique(units)); err != nil {
		return err
	}
	stats.SQL++
	if _, err := q.LockOutboxNodes(ctx, sortedUnique(nodes)); err != nil {
		return err
	}
	stats.SQL++
	_, err := q.LockOutboxAttempts(ctx, sortedUnique(attempts))
	return err
}

func sortedUnique[T ~int64 | ~string](values []T) []T {
	slices.Sort(values)
	return slices.Compact(values)
}

type Disposition string

const (
	Published Disposition = "PUBLISHED"
	Retry     Disposition = "PENDING"
)

type UpdateResult string

const (
	Updated       UpdateResult = "UPDATED"
	OwnershipLost UpdateResult = "OWNERSHIP_LOST"
	StateConflict UpdateResult = "STATE_CONFLICT"
)

// Settle 提供单条持久裁决。WP2 可基于相同约束批量回写。
func (s *Store) Settle(ctx context.Context, token Ownership, disposition Disposition, delay time.Duration) (UpdateResult, error) {
	if token.MessageID == "" || token.Owner == "" || token.Generation < 1 ||
		(disposition != Published && disposition != Retry) || delay < 0 || delay > MaxLease || (disposition == Published && delay != 0) {
		return "", errors.New("Outbox 回写参数无效")
	}
	for retries := 0; ; retries++ {
		result, err := s.settle(ctx, token, disposition, delay)
		if !retry(ctx, retries, err) {
			return result, err
		}
	}
}

func (s *Store) settle(ctx context.Context, token Ownership, disposition Disposition, delay time.Duration) (UpdateResult, error) {
	candidate, err := mysqlquery.New(s.db).ReadOutboxParents(ctx, token.MessageID)
	if errors.Is(err, sql.ErrNoRows) {
		return StateConflict, nil
	}
	if err != nil {
		return "", err
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	q := mysqlquery.New(tx)
	var stats ClaimStats
	if err = lockParents(ctx, q, []mysqlquery.ScanDueOutboxRow{mysqlquery.ScanDueOutboxRow(candidate)}, &stats); err != nil {
		return "", err
	}
	row, err := q.LockOutboxForResult(ctx, token.MessageID)
	if errors.Is(err, sql.ErrNoRows) {
		return StateConflict, nil
	}
	if err != nil {
		return "", err
	}
	if row.ClaimGeneration != token.Generation {
		return OwnershipLost, nil
	}
	if row.Status != "CLAIMED" {
		return StateConflict, nil
	}
	if !row.Owner.Valid || row.Owner.String != token.Owner || !row.LeaseValid.Bool {
		return OwnershipLost, nil
	}
	n, err := q.ApplyOutboxResult(ctx, mysqlquery.ApplyOutboxResultParams{
		NewStatus: string(disposition), DelayUs: int32(delay.Microseconds()), MessageID: token.MessageID,
		ExpectedOwner: sql.NullString{String: token.Owner, Valid: true}, ExpectedGeneration: token.Generation,
	})
	if err != nil {
		return "", err
	}
	if n == 0 {
		row, err = q.LockOutboxForResult(ctx, token.MessageID)
		if err != nil {
			return "", err
		}
		if !row.LeaseValid.Bool {
			return OwnershipLost, nil
		}
		return StateConflict, nil
	}
	if err = tx.Commit(); err != nil {
		return "", errors.Join(ErrCommitUnknown, err)
	}
	return Updated, nil
}

func retry(ctx context.Context, retries int, err error) bool {
	var e *driver.MySQLError
	if retries >= 2 || errors.Is(err, ErrCommitUnknown) || !errors.As(err, &e) || (e.Number != 1213 && e.Number != 1205) {
		return false
	}
	timer := time.NewTimer(time.Duration(retries+1) * 10 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
