// Package scheduler 实现模型 B 的 T4 原子资源占用和版本移交。
package scheduler

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/gemhr/TaskMesh/internal/controller/generation"
	"github.com/gemhr/TaskMesh/internal/platform/mysql/mysqlquery"
	"github.com/gemhr/TaskMesh/internal/platform/observability"
	driver "github.com/go-sql-driver/mysql"
)

var (
	ErrIneligible    = errors.New("调度条件已变化")
	ErrNoResource    = errors.New("当前无可用的匹配资源")
	ErrCommitUnknown = errors.New("T4 提交结果未知")
)

const (
	workers              = 2
	resourceLeaseSeconds = 900
)

type Service struct{ db *sql.DB }

func New(db *sql.DB) *Service { return &Service{db: db} }

type Candidate struct {
	Job, Environment, Resource, Epoch int64
	Executor                          string
	Ordinal                           int
}
type Binding struct {
	Unit, Attempt, Resource, Token int64
	MessageID                      string
}

// Resolve 使用首版本的稳定业务身份读取实际已提交的绑定，历史事实仍可查询。
func (s *Service) Resolve(ctx context.Context, job, environment int64) (Binding, error) {
	return readBinding(ctx, s.db, job, environment, 0)
}

func readBinding(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, job, environment int64, ordinal int) (Binding, error) {
	var b Binding
	err := q.QueryRowContext(ctx, `SELECT u.id,a.id,a.resource_id,a.resource_fencing_token,o.message_id
 FROM execution_units u JOIN execution_attempts a ON a.execution_unit_id=u.id AND a.attempt_no=1
 JOIN resource_leases l ON l.resource_id=a.resource_id AND l.fencing_token=a.resource_fencing_token AND l.environment_run_id=u.environment_run_id
 JOIN outbox_events o ON o.attempt_id=a.id AND o.command_kind='EXECUTE'
 WHERE u.job_id=? AND u.environment_run_id=? AND u.version_ordinal=?`, job, environment, ordinal).Scan(&b.Unit, &b.Attempt, &b.Resource, &b.Token, &b.MessageID)
	return b, err
}

func (s *Service) Allocate(ctx context.Context, c Candidate) (Binding, error) {
	ctx, cancel := context.WithTimeout(ctx, 650*time.Millisecond)
	defer cancel()
	for attempt := 0; ; attempt++ {
		b, err := s.allocate(ctx, c)
		if errors.Is(err, ErrCommitUnknown) {
			saved, readErr := readBinding(ctx, s.db, c.Job, c.Environment, c.Ordinal)
			if readErr == nil {
				return saved, nil
			}
			return Binding{}, errors.Join(err, readErr)
		}
		var mysqlErr *driver.MySQLError
		if attempt >= 2 || !errors.As(err, &mysqlErr) || (mysqlErr.Number != 1213 && mysqlErr.Number != 1205) {
			return b, err
		}
		select {
		case <-ctx.Done():
			return Binding{}, ctx.Err()
		case <-time.After(time.Duration(10+rand.IntN(21)) * time.Millisecond):
		}
	}
}

func (s *Service) allocate(ctx context.Context, c Candidate) (Binding, error) {
	var b Binding
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return b, err
	}
	defer tx.Rollback()
	var active bool
	if err = tx.QueryRowContext(ctx, `SELECT stop_reason IS NULL AND status IN ('ACTIVE','GENERATING') FROM jobs WHERE id=? FOR SHARE`, c.Job).Scan(&active); err != nil {
		return b, err
	}
	var state, resourceType, capability string
	var ordinal, batch int
	var dueMicros int64
	var waitMicros sql.NullInt64
	var source string
	var base int
	var due, allowed bool
	metric := observability.From(ctx)
	projection := `SELECT status,current_ordinal,batch_no,resource_type,capability, next_schedule_at<=UTC_TIMESTAMP(6),
 COALESCE(JSON_CONTAINS(candidate_resource_ids,CAST(? AS JSON)),TRUE)`
	values := []any{&state, &ordinal, &batch, &resourceType, &capability, &due, &allowed}
	if metric != nil {
		projection += `,GREATEST(0,TIMESTAMPDIFF(MICROSECOND,next_schedule_at,UTC_TIMESTAMP(6))),
 source,COALESCE(base_priority,1)`
		values = append(values, &dueMicros, &source, &base)
	}
	err = tx.QueryRowContext(ctx, projection+` FROM environment_runs WHERE id=? AND job_id=? FOR UPDATE`, c.Resource, c.Environment, c.Job).Scan(values...)
	if err != nil {
		return b, err
	}
	if !active || ordinal != c.Ordinal || (ordinal == 0 && state != "PLANNED") || (ordinal > 0 && state != "HANDOFF") {
		b, err = readBinding(ctx, tx, c.Job, c.Environment, c.Ordinal)
		if errors.Is(err, sql.ErrNoRows) {
			err = ErrIneligible
		}
		return b, err
	}
	var paused bool
	if err = tx.QueryRowContext(ctx, `SELECT COALESCE((SELECT paused FROM ci_admission_events WHERE environment_run_id=? ORDER BY id DESC LIMIT 1),FALSE)`, c.Environment).Scan(&paused); err != nil {
		return b, err
	}
	if paused || !due {
		return b, ErrIneligible
	}
	if ordinal == 0 && !allowed {
		return b, ErrNoResource
	}
	var ready bool
	if err = tx.QueryRowContext(ctx, `SELECT status='DONE' FROM job_batches WHERE job_id=? AND batch_no=?`, c.Job, batch).Scan(&ready); err != nil {
		return b, err
	}
	if !ready {
		return b, ErrIneligible
	}
	var unit int64
	var key int
	err = tx.QueryRowContext(ctx, `SELECT id,plan_key FROM execution_units
 WHERE job_id=? AND batch_no=? AND kind='VERSION' AND environment_run_id=? AND version_ordinal=?
 AND status='PLANNED' AND current_attempt_id IS NULL FOR UPDATE`, c.Job, batch, c.Environment, ordinal).Scan(&unit, &key)
	if errors.Is(err, sql.ErrNoRows) {
		return b, ErrIneligible
	}
	if err != nil {
		return b, err
	}
	var cases int
	if err = tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM case_executions WHERE execution_unit_id=?", unit).Scan(&cases); err != nil {
		return b, err
	}
	var epoch int64
	err = tx.QueryRowContext(ctx, `SELECT n.session_epoch FROM executor_nodes n WHERE n.id=? AND n.session_epoch=? AND n.lease_until>UTC_TIMESTAMP(6)
 AND EXISTS(SELECT 1 FROM executor_bindings WHERE executor_id=n.id AND NOT retired)
 AND EXISTS(SELECT 1 FROM executor_registrations WHERE executor_id=n.id AND session_epoch=n.session_epoch) FOR SHARE`, c.Executor, c.Epoch).Scan(&epoch)
	if errors.Is(err, sql.ErrNoRows) {
		return b, ErrNoResource
	}
	if err != nil {
		return b, err
	}
	var token int64
	if ordinal > 0 {
		token, err = s.handoffResource(ctx, tx, c)
	} else {
		err = tx.QueryRowContext(ctx, `SELECT fencing_token FROM environment_resources
 WHERE id=? AND executor_id=? AND resource_type=? AND capability=? AND health='HEALTHY' AND state='AVAILABLE'
  AND fencing_token<9223372036854775807 FOR UPDATE SKIP LOCKED`, c.Resource, c.Executor, resourceType, capability).Scan(&token)
	}
	if errors.Is(err, sql.ErrNoRows) {
		return b, ErrNoResource
	}
	if err != nil {
		return b, err
	}
	var digest string
	if err = tx.QueryRowContext(ctx, "SELECT digest FROM manifests WHERE job_id=?", c.Job).Scan(&digest); err != nil {
		return b, err
	}
	if ordinal == 0 {
		token++
		if err = one(tx.ExecContext(ctx, `UPDATE environment_resources SET state='OCCUPIED',environment_run_id=?,fencing_token=?,
 lease_until=TIMESTAMPADD(SECOND,?,UTC_TIMESTAMP(6)) WHERE id=? AND state='AVAILABLE'`, c.Environment, token, resourceLeaseSeconds, c.Resource)); err != nil {
			return b, err
		}
		if err = one(tx.ExecContext(ctx, `INSERT INTO resource_leases
 (resource_id,fencing_token,environment_run_id,executor_id,session_epoch,allocated_at) VALUES(?,?,?,?,?,UTC_TIMESTAMP(6))`, c.Resource, token, c.Environment, c.Executor, epoch)); err != nil {
			return b, err
		}
	}
	res, err := tx.ExecContext(ctx, `INSERT INTO execution_attempts
 (execution_unit_id,attempt_no,executor_id,executor_session_epoch,resource_id,resource_fencing_token) VALUES(?,1,?,?,?,?)`, unit, c.Executor, epoch, c.Resource, token)
	if err != nil {
		return b, err
	}
	attempt, err := res.LastInsertId()
	if err != nil {
		return b, err
	}
	message := fmt.Sprintf("execute-%d", attempt)
	envelope, err := json.Marshal(generation.Envelope{Version: 1, Kind: "EXECUTE", MessageID: message, UnitID: unit, AttemptID: attempt,
		ExecutorID: c.Executor, Epoch: epoch, ManifestID: c.Job, Digest: digest, PlanKey: key, ResourceID: c.Resource, ResourceToken: token, CaseCount: cases})
	if err != nil {
		return b, err
	}
	if err = one(tx.ExecContext(ctx, `INSERT INTO outbox_events(message_id,attempt_id,command_kind,envelope) VALUES(?,?,'EXECUTE',?)`, message, attempt, string(envelope))); err != nil {
		return b, err
	}
	if err = one(tx.ExecContext(ctx, `UPDATE execution_units SET status='DISPATCHED',current_attempt_id=? WHERE id=? AND current_attempt_id IS NULL`, attempt, unit)); err != nil {
		return b, err
	}
	if err = one(tx.ExecContext(ctx, `UPDATE environment_runs SET status='ACTIVE',last_schedule_at=UTC_TIMESTAMP(6),last_schedule_outcome='ALLOCATED' WHERE id=? AND status=? AND current_ordinal=?
 AND EXISTS(SELECT 1 FROM executor_nodes WHERE id=? AND session_epoch=? AND lease_until>UTC_TIMESTAMP(6))`, c.Environment, state, ordinal, c.Executor, epoch)); err != nil {
		return b, err
	}
	if metric != nil && ordinal == 0 {
		if err = tx.QueryRowContext(ctx, `SELECT GREATEST(0,TIMESTAMPDIFF(MICROSECOND,e.resource_wait_started_at,l.allocated_at))
 FROM resource_leases l JOIN environment_runs e ON e.id=l.environment_run_id
 WHERE l.resource_id=? AND l.fencing_token=?`, c.Resource, token).Scan(&waitMicros); err != nil {
			return b, err
		}
	}
	if err = tx.Commit(); err != nil {
		return b, errors.Join(ErrCommitUnknown, err)
	}
	if metric != nil && ordinal == 0 {
		switch source {
		case "CI":
			source = "ci"
		case "MANUAL":
			source = "manual"
		default:
			source = "unknown"
		}
		priority := [...]string{"low", "normal", "high"}[base]
		metric.Event("scheduler_assignment_"+source, priority, 1)
		if waitMicros.Valid {
			metric.SchedulerWait(source, priority, time.Duration(waitMicros.Int64)*time.Microsecond)
		} else {
			metric.Event("scheduler_wait_unknown", source, 1)
		}
	}
	metric.Observe("scheduler_eligibility_lag", "allocated", time.Duration(dueMicros)*time.Microsecond)
	return Binding{Unit: unit, Attempt: attempt, Resource: c.Resource, Token: token, MessageID: message}, nil
}

func one(res sql.Result, err error) error {
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err == nil && n != 1 {
		return ErrIneligible
	}
	return err
}

// Run 的游标逐 Job 轮转。每轮每个 Job 只尝试一个 ready 环境。
func (s *Service) Run(ctx context.Context, log *slog.Logger) {
	var group sync.WaitGroup
	for range workers {
		group.Go(func() { s.run(ctx, log) })
	}
	group.Go(func() { s.quarantineExpired(ctx, log) })
	group.Wait()
}

func (s *Service) run(ctx context.Context, log *slog.Logger) {
	q := mysqlquery.New(s.db)
	var after int64
	for ctx.Err() == nil {
		work, cancel := context.WithTimeout(ctx, time.Second)
		measure := observability.From(ctx).Start("scheduler_scan")
		jobs, err := q.SchedulerJobs(work, after)
		if err == nil {
			measure("ok")
		} else {
			measure("error")
		}
		cancel()
		progress := s.sharedRound(ctx, q, log)
		for _, job := range jobs {
			after = job
			bound, e := s.scheduleOne(ctx, q, job, log)
			progress = progress || bound
			if e != nil && ctx.Err() == nil {
				log.Warn("resource_schedule_retry", "job_id", job, "error", e)
			}
		}
		if err != nil && ctx.Err() == nil {
			log.Warn("resource_scan_retry", "error", err)
		}
		if err == nil && len(jobs) == 0 && after != 0 {
			after = 0
			continue
		}
		delay := 100 * time.Millisecond
		if progress || len(jobs) == 16 {
			delay = 5 * time.Millisecond
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}

func (s *Service) scheduleOne(ctx context.Context, q *mysqlquery.Queries, job int64, log *slog.Logger) (scheduled bool, outcomeErr error) {
	measure := observability.From(ctx).Start("scheduler_candidate")
	outcome := "idle"
	defer func() {
		if outcomeErr != nil {
			outcome = "error"
		} else if scheduled {
			outcome = "allocated"
		}
		measure(outcome)
	}()
	ctx, cancel := context.WithTimeout(ctx, 1200*time.Millisecond)
	defer cancel()
	env, err := q.SchedulerEnvironment(ctx, job)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if env.Status == "HANDOFF" {
		c := Candidate{Job: job, Environment: env.ID, Ordinal: int(env.CurrentOrdinal)}
		err = s.db.QueryRowContext(ctx, `SELECT r.id,l.executor_id,l.session_epoch FROM environment_resources r
 JOIN resource_leases l ON l.resource_id=r.id AND l.fencing_token=r.fencing_token WHERE r.environment_run_id=?`, env.ID).Scan(&c.Resource, &c.Executor, &c.Epoch)
		if err == nil {
			_, err = s.Allocate(ctx, c)
			if err == nil {
				return true, nil
			}
		}
		if err != nil && !errors.Is(err, ErrIneligible) && !errors.Is(err, ErrNoResource) && !errors.Is(err, sql.ErrNoRows) {
			return false, err
		}
	}
	outcome = "no_resource"
	_, err = s.db.ExecContext(ctx, `UPDATE environment_runs SET next_schedule_at=TIMESTAMPADD(SECOND,1,UTC_TIMESTAMP(6))
 WHERE id=? AND status IN ('PLANNED','HANDOFF') AND next_schedule_at<=UTC_TIMESTAMP(6)`, env.ID)
	return false, err
}
