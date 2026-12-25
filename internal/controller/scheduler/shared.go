package scheduler

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	"github.com/gemhr/TaskMesh/internal/platform/mysql/mysqlquery"
	"github.com/gemhr/TaskMesh/internal/platform/observability"
)

const AgingInterval = 30 * time.Minute

const dueBand = `SELECT e.id,e.job_id,e.resource_type,e.capability,e.source,COALESCE(e.base_priority,1),
 e.candidate_resource_ids,
 TIMESTAMPDIFF(MICROSECOND,'1970-01-01',e.resource_wait_started_at),
 TIMESTAMPDIFF(MICROSECOND,'1970-01-01',COALESCE(e.resource_wait_started_at,e.legacy_policy_at)),
 TIMESTAMPDIFF(MICROSECOND,'1970-01-01',UTC_TIMESTAMP(6))
 FROM environment_runs e FORCE INDEX(environment_priority_due)
 JOIN jobs j ON j.id=e.job_id
 JOIN job_batches b ON b.job_id=e.job_id AND b.batch_no=e.batch_no
 WHERE e.status='PLANNED' AND e.base_priority <=> ? AND e.next_schedule_at<=UTC_TIMESTAMP(6)
 AND NOT COALESCE((SELECT paused FROM ci_admission_events WHERE environment_run_id=e.id ORDER BY id DESC LIMIT 1),FALSE)
 AND b.status='DONE' AND j.stop_reason IS NULL AND j.status IN ('ACTIVE','GENERATING')
 ORDER BY e.next_schedule_at,e.id LIMIT 16`

const dueQueue = "(" + dueBand + ") UNION ALL (" + dueBand + ") UNION ALL (" + dueBand + ") UNION ALL (" + dueBand + ")"

type waitingEnvironment struct {
	id, job                          int64
	resourceType, capability, source string
	base, effective                  int
	candidates                       []byte
	start, policy                    sql.NullTime
	now                              time.Time
}

func effectivePriority(base int, start sql.NullTime, now time.Time) int {
	if !start.Valid {
		return base
	}
	return min(2, base+int(max(0, now.Sub(start.Time))/AgingInterval))
}

func (s *Service) waiting(ctx context.Context, agingTime *time.Time) ([]waitingEnvironment, error) {
	rows, err := s.db.QueryContext(ctx, dueQueue, nil, 0, 1, 2)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var queue []waitingEnvironment
	for rows.Next() {
		var e waitingEnvironment
		var start, policy sql.NullInt64
		var now int64
		if err := rows.Scan(&e.id, &e.job, &e.resourceType, &e.capability, &e.source, &e.base, &e.candidates, &start, &policy, &now); err != nil {
			return nil, err
		}
		e.start = sql.NullTime{Time: time.UnixMicro(start.Int64).UTC(), Valid: start.Valid}
		e.policy = sql.NullTime{Time: time.UnixMicro(policy.Int64).UTC(), Valid: policy.Valid}
		e.now = time.UnixMicro(now).UTC()
		ageAt := e.now
		if agingTime != nil {
			ageAt = *agingTime
		}
		e.effective = effectivePriority(e.base, e.policy, ageAt)
		queue = append(queue, e)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	slices.SortFunc(queue, func(a, b waitingEnvironment) int {
		if n := cmp.Compare(b.effective, a.effective); n != 0 {
			return n
		}
		if a.policy.Valid && b.policy.Valid {
			if n := a.policy.Time.Compare(b.policy.Time); n != 0 {
				return n
			}
		} else if a.policy.Valid != b.policy.Valid {
			if a.policy.Valid {
				return 1
			}
			return -1
		}
		return cmp.Compare(a.id, b.id)
	})
	return queue, nil
}

const listedResources = `SELECT r.id,r.executor_id,n.session_epoch
 FROM JSON_TABLE(?, '$[*]' COLUMNS(id BIGINT PATH '$' ERROR ON ERROR)) c
 STRAIGHT_JOIN environment_resources r ON r.id=c.id
 JOIN executor_nodes n ON n.id=r.executor_id AND n.lease_until>UTC_TIMESTAMP(6)
 JOIN executor_bindings b ON b.executor_id=n.id AND NOT b.retired
 JOIN executor_registrations g ON g.executor_id=n.id AND g.session_epoch=n.session_epoch
 WHERE r.resource_type=? AND r.capability=? AND r.health='HEALTHY' AND r.state='AVAILABLE' ORDER BY r.id`

func (s *Service) resources(ctx context.Context, q *mysqlquery.Queries, e waitingEnvironment) ([]mysqlquery.SchedulerResourcesRow, error) {
	if len(e.candidates) == 0 {
		return q.SchedulerResources(ctx, mysqlquery.SchedulerResourcesParams{ResourceType: e.resourceType, Capability: e.capability})
	}
	rows, err := s.db.QueryContext(ctx, listedResources, string(e.candidates), e.resourceType, e.capability)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []mysqlquery.SchedulerResourcesRow
	for rows.Next() {
		var r mysqlquery.SchedulerResourcesRow
		if err := rows.Scan(&r.ID, &r.ExecutorID, &r.SessionEpoch); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *Service) scheduleWaiting(ctx context.Context, q *mysqlquery.Queries, log *slog.Logger, e waitingEnvironment) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, 1200*time.Millisecond)
	defer cancel()
	m := observability.From(ctx)
	source := strings.ToLower(e.source)
	if source != "ci" && source != "manual" {
		source = "unknown"
	}
	priority := [...]string{"low", "normal", "high"}[e.base]
	operation := "scheduler_t4_" + source + "_" + priority
	if e.effective > e.base {
		m.Event("scheduler_aging", source, 1)
	}
	resources, err := s.resources(ctx, q, e)
	if err != nil {
		return false, err
	}
	outcome := "NO_RESOURCE"
	for _, r := range resources {
		elapsed := m.Start(operation)
		b, err := s.Allocate(ctx, Candidate{Job: e.job, Environment: e.id, Resource: r.ID, Executor: r.ExecutorID, Epoch: r.SessionEpoch})
		switch {
		case err == nil:
			elapsed("accepted")
			log.Debug("resource_allocated", "job_id", e.job, "environment_id", e.id, "resource_id", b.Resource, "attempt_id", b.Attempt)
			return true, nil
		case errors.Is(err, ErrIneligible):
			elapsed("ineligible")
			return false, nil
		case errors.Is(err, ErrNoResource):
			elapsed("competition")
			outcome = "COMPETITION"
		default:
			elapsed("error")
			return false, err
		}
	}
	delay := 750 + rand.IntN(501)
	result, err := s.db.ExecContext(ctx, `UPDATE environment_runs e
 SET e.next_schedule_at=TIMESTAMPADD(MICROSECOND,?,UTC_TIMESTAMP(6)),e.last_schedule_at=UTC_TIMESTAMP(6),
 e.last_schedule_outcome=?,e.legacy_policy_at=IF(e.resource_wait_started_at IS NULL,COALESCE(e.legacy_policy_at,UTC_TIMESTAMP(6)),NULL)
 WHERE e.id=? AND e.status='PLANNED' AND e.next_schedule_at<=UTC_TIMESTAMP(6) `, delay*1000, outcome, e.id)
	if err == nil {
		n, e := result.RowsAffected()
		if e != nil {
			return false, e
		}
		if n == 1 {
			m.Event("scheduler_backoff", strings.ToLower(outcome), 1)
		}
	}
	return false, err
}

func (s *Service) sharedRound(ctx context.Context, q *mysqlquery.Queries, log *slog.Logger) bool {
	scan, cancel := context.WithTimeout(ctx, time.Second)
	measure := observability.From(ctx).Start("scheduler_shared_scan")
	queue, err := s.waiting(scan, nil)
	cancel()
	if err != nil {
		measure("error")
		if ctx.Err() == nil || !errors.Is(err, context.Canceled) {
			log.Warn("shared_schedule_scan", "error", err)
		}
		return false
	}
	measure("ok")
	m := observability.From(ctx)
	counts := map[string]int{}
	for _, e := range queue {
		p := [...]string{"low", "normal", "high"}
		counts["source_"+strings.ToLower(e.source)]++
		counts["base_"+p[e.base]]++
		counts["effective_"+p[e.effective]]++
		if e.start.Valid {
			counts["oldest_seconds"] = max(counts["oldest_seconds"], int(e.now.Sub(e.start.Time)/time.Second))
		}
	}
	for _, key := range []string{"source_ci", "source_manual", "base_low", "base_normal", "base_high", "effective_low", "effective_normal", "effective_high", "oldest_seconds"} {
		m.Set("scheduler_due_sample_"+key, counts[key])
	}
	progress := false
	for _, e := range queue {
		bound, err := s.scheduleWaiting(ctx, q, log, e)
		progress = progress || bound
		if err != nil && !errors.Is(err, context.Canceled) {
			log.Warn("shared_schedule_retry", "job_id", e.job, "environment_id", e.id, "error", err)
		}
	}
	return progress
}
