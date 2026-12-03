package jobstop

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	driver "github.com/go-sql-driver/mysql"
)

var (
	ErrInvalid  = errors.New("invalid stop request")
	ErrConflict = errors.New("stop conflicts with current state or identity")
	ErrUnknown  = errors.New("stop commit outcome unknown")
)

type Fact struct {
	JobID       int64  `json:"job_id"`
	RequestID   string `json:"request_id"`
	Version     int64  `json:"version"`
	Source      string `json:"source"`
	Reason      string `json:"reason"`
	AcceptedAt  string `json:"accepted_at"`
	ScopeClosed bool   `json:"scope_closed"`
	State       string `json:"state"`
}

const SelectFact = `SELECT request_id,version,source,reason,DATE_FORMAT(accepted_at,'%Y-%m-%dT%H:%i:%s.%fZ'),scope_closed FROM job_stops WHERE job_id=?`

func Read(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, id int64, state string) (Fact, error) {
	f := Fact{JobID: id, State: state}
	err := q.QueryRowContext(ctx, SelectFact, id).Scan(&f.RequestID, &f.Version, &f.Source, &f.Reason, &f.AcceptedAt, &f.ScopeClosed)
	return f, err
}

type Service struct{ db *sql.DB }

func New(db *sql.DB) *Service { return &Service{db: db} }

func (s *Service) Cancel(ctx context.Context, job int64, key, reason string) (Fact, error) {
	return s.accept(ctx, job, key, reason, "OPERATOR", nil)
}

// FailGeneration 仅接收 Planner 已裁决的永久失败。batch 为 nil 表示 T2 发布 Manifest 前失败。
func (s *Service) FailGeneration(ctx context.Context, job int64, key, reason string, batch *BatchClaim) (Fact, error) {
	return s.accept(ctx, job, key, reason, "PLANNER", batch)
}

type BatchClaim struct {
	Number     int
	Owner      string
	Generation int64
}

func (s *Service) accept(ctx context.Context, job int64, key, reason, source string, batch *BatchClaim) (Fact, error) {
	if job < 1 || len(key) < 1 || len(key) > 128 || strings.TrimSpace(key) != key || !utf8.ValidString(key) ||
		len(reason) > 255 || !utf8.ValidString(reason) || strings.TrimSpace(reason) == "" {
		return Fact{}, ErrInvalid
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	for i := 0; i < 3; i++ {
		f, err := s.once(ctx, job, key, reason, source, batch)
		var problem *driver.MySQLError
		if !errors.As(err, &problem) || (problem.Number != 1213 && problem.Number != 1205) || i == 2 {
			return f, err
		}
		select {
		case <-ctx.Done():
			return Fact{}, ctx.Err()
		case <-time.After(time.Duration(i+1) * 15 * time.Millisecond):
		}
	}
	return Fact{}, ErrUnknown
}

func (s *Service) once(ctx context.Context, job int64, key, reason, source string, batch *BatchClaim) (Fact, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return Fact{}, err
	}
	defer tx.Rollback()
	var state string
	var old sql.NullString
	if err = tx.QueryRowContext(ctx, "SELECT status,stop_reason FROM jobs WHERE id=? FOR UPDATE", job).Scan(&state, &old); err != nil {
		return Fact{}, err
	}
	if old.Valid {
		f, err := Read(ctx, tx, job, state)
		if errors.Is(err, sql.ErrNoRows) {
			return Fact{}, ErrConflict
		}
		if err != nil || f.Source != source || f.RequestID != key {
			return f, err
		}
		if f.Reason != reason || source == "PLANNER" && f.ScopeClosed != (batch == nil) {
			return Fact{}, ErrConflict
		}
		if batch != nil {
			var sameBatch bool
			err = tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM job_batches WHERE job_id=? AND batch_no=? AND status='FAILED')", job, batch.Number).Scan(&sameBatch)
			if err != nil {
				return Fact{}, err
			}
			if !sameBatch {
				return Fact{}, ErrConflict
			}
		}
		return f, nil
	}
	if state != "ACCEPTED" && state != "GENERATING" && state != "ACTIVE" {
		return Fact{}, ErrConflict
	}
	var manifest bool
	if err = tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM manifests WHERE job_id=?)", job).Scan(&manifest); err != nil {
		return Fact{}, err
	}
	next := "CANCELLING"
	if source == "PLANNER" {
		next = "FAILING"
		if manifest != (batch != nil) {
			return Fact{}, ErrConflict
		}
		if batch != nil {
			res, e := tx.ExecContext(ctx, `UPDATE job_batches SET status='FAILED',owner=NULL,lease_until=NULL
   WHERE job_id=? AND batch_no=? AND status='CLAIMED' AND BINARY owner=? AND claim_generation=? AND lease_until>UTC_TIMESTAMP(6)`,
				job, batch.Number, batch.Owner, batch.Generation)
			if e = one(res, e); e != nil {
				return Fact{}, e
			}
		}
	}
	if err = one(tx.ExecContext(ctx, "UPDATE jobs SET status=?,stop_reason=? WHERE id=? AND stop_reason IS NULL", next, reason, job)); err != nil {
		return Fact{}, err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO job_stops(job_id,request_id,source,reason,accepted_at,scope_closed,sweep_done)
 VALUES (?,?,?,?,UTC_TIMESTAMP(6),?,?)`, job, key, source, reason, !manifest, !manifest); err != nil {
		return Fact{}, err
	}
	f, err := Read(ctx, tx, job, next)
	if err != nil {
		return Fact{}, err
	}
	if err = tx.Commit(); err != nil {
		return Fact{}, ErrUnknown
	}
	return f, nil
}

func one(res sql.Result, err error) error {
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrConflict
	}
	return nil
}
