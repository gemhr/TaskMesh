package api

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
)

var opsExecutorID = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)

const opsJobs = `SELECT id,JSON_OBJECT('job_id',id,'state',status,'stop_recorded',stop_reason IS NOT NULL,
 'generated_at_utc',generated_at) FROM jobs FORCE INDEX(lifecycle_job_status)
 WHERE status=? AND id>? ORDER BY id LIMIT ?`

const opsEnvironmentFields = `JSON_OBJECT('job_id',e.job_id,'environment_run_id',e.id,'state',e.status,
 'version_ordinal',e.current_ordinal,'next_eligible_at_utc',e.next_schedule_at,
 'batch_status',b.status,'stopping',j.stop_reason IS NOT NULL,
 'source',e.source,'base_priority',ELT(COALESCE(e.base_priority,1)+1,'LOW','NORMAL','HIGH'),
 'historical_priority_known',e.base_priority IS NOT NULL,
 'effective_priority',ELT(LEAST(2,COALESCE(e.base_priority,1)+GREATEST(0,
 COALESCE(TIMESTAMPDIFF(SECOND,COALESCE(e.resource_wait_started_at,e.legacy_policy_at),UTC_TIMESTAMP(6)),0)) DIV 1800)+1,'LOW','NORMAL','HIGH'),
 'wait_started_at_utc',e.resource_wait_started_at,'legacy_policy_at_utc',e.legacy_policy_at,
 'wait_seconds',TIMESTAMPDIFF(SECOND,e.resource_wait_started_at,COALESCE(l.allocated_at,UTC_TIMESTAMP(6))),
 'allocated_at_utc',l.allocated_at,'candidate_resource_ids',e.candidate_resource_ids,
 'selection',CASE WHEN e.candidate_resource_ids IS NULL THEN 'COMPATIBILITY' WHEN JSON_LENGTH(e.candidate_resource_ids)=1 THEN 'PINNED' ELSE 'CANDIDATES' END,
 'last_schedule_at_utc',e.last_schedule_at,'last_schedule_outcome',e.last_schedule_outcome,
 'backing_off',e.status='PLANNED' AND b.status='DONE' AND e.next_schedule_at>UTC_TIMESTAMP(6) AND j.stop_reason IS NULL,
 'candidate_observations',IF(e.candidate_resource_ids IS NULL,NULL,(SELECT JSON_ARRAYAGG(JSON_OBJECT(
 'resource_id',ids.id,'state',r.state,'health',r.health,'compatible',r.resource_type=e.resource_type AND r.capability=e.capability))
 FROM JSON_TABLE(COALESCE(e.candidate_resource_ids,JSON_ARRAY()),'$[*]' COLUMNS(id BIGINT PATH '$')) ids
 LEFT JOIN environment_resources r ON r.id=ids.id)),
 'matching_available_resource',IF(e.candidate_resource_ids IS NULL,EXISTS(SELECT 1 FROM environment_resources r FORCE INDEX(resource_match)
 JOIN executor_nodes n ON n.id=r.executor_id JOIN executor_bindings x ON x.executor_id=n.id AND NOT x.retired
 JOIN executor_registrations g ON g.executor_id=n.id AND g.session_epoch=n.session_epoch
 WHERE r.resource_type=e.resource_type AND r.capability=e.capability AND r.health='HEALTHY'
 AND r.state='AVAILABLE' AND n.lease_until>UTC_TIMESTAMP(6)),
 EXISTS(SELECT 1 FROM JSON_TABLE(COALESCE(e.candidate_resource_ids,JSON_ARRAY()),'$[*]' COLUMNS(id BIGINT PATH '$')) ids
 STRAIGHT_JOIN environment_resources r ON r.id=ids.id AND r.resource_type=e.resource_type AND r.capability=e.capability
 JOIN executor_nodes n ON n.id=r.executor_id AND n.lease_until>UTC_TIMESTAMP(6)
 JOIN executor_bindings x ON x.executor_id=n.id AND NOT x.retired
 JOIN executor_registrations g ON g.executor_id=n.id AND g.session_epoch=n.session_epoch
 WHERE r.state='AVAILABLE' AND r.health='HEALTHY')))`

const opsEnvironmentJoins = ` JOIN job_batches b ON b.job_id=e.job_id AND b.batch_no=e.batch_no
 JOIN jobs j ON j.id=e.job_id
 LEFT JOIN LATERAL (SELECT MIN(allocated_at) AS allocated_at FROM resource_leases WHERE environment_run_id=e.id) l ON TRUE`

const opsEnvironments = `SELECT e.environment_plan_key,` + opsEnvironmentFields +
	` FROM (SELECT * FROM environment_runs WHERE job_id=? AND environment_plan_key>? ORDER BY environment_plan_key LIMIT ?) e` +
	opsEnvironmentJoins + ` ORDER BY e.environment_plan_key`

const opsWaiting = `SELECT e.id,` + opsEnvironmentFields +
	` FROM (SELECT * FROM environment_runs FORCE INDEX(environment_wait_ops) WHERE status='PLANNED' AND id>?
 ORDER BY id LIMIT ?) e` + opsEnvironmentJoins + ` ORDER BY e.id`

const opsUnits = `SELECT plan_key,JSON_OBJECT('unit_id',id,'environment_run_id',environment_run_id,
 'version_ordinal',version_ordinal,'state',status,'attempt_id',current_attempt_id)
 FROM execution_units WHERE job_id=? AND plan_key>? ORDER BY plan_key LIMIT ?`

const opsAttemptFields = `JSON_OBJECT('attempt_id',a.id,'unit_id',u.id,'job_id',u.job_id,'resource_id',a.resource_id,
 'epoch',a.executor_session_epoch,'state',a.status,'current_unit_attempt',u.current_attempt_id=a.id,
 'session_live',a.executor_session_epoch=n.session_epoch AND n.lease_until>UTC_TIMESTAMP(6) AND NOT b.retired,
 'launch_id',g.launch_id,'result_accepted',t.attempt_id IS NOT NULL,'t10_decision',s.decision,
 'historical_execution_needs_review',g.attempt_id IS NOT NULL AND s.attempt_id IS NULL AND
 (a.executor_session_epoch<>n.session_epoch OR a.status='RECONCILING'),
 'resource_settled',z.attempt_id IS NOT NULL,
 'case_history_archived',EXISTS(SELECT 1 FROM archived_case_result_history c WHERE c.attempt_id=a.id),'outbox_status',o.status,'outbox_message_id',o.message_id,
 'outbox_retry_count',o.retry_count,'outbox_claim_generation',o.claim_generation,
 'outbox_lease_until_utc',o.lease_until,'outbox_available_at_utc',o.available_at)`

const opsAttemptTables = ` FROM execution_attempts a JOIN execution_units u ON u.id=a.execution_unit_id JOIN executor_nodes n ON n.id=a.executor_id
 JOIN executor_bindings b ON b.executor_id=n.id
 LEFT JOIN execution_start_grants g ON g.attempt_id=a.id LEFT JOIN execution_reports t ON t.attempt_id=a.id AND t.report_seq=1
 LEFT JOIN execution_safety_evidence s ON s.attempt_id=a.id LEFT JOIN resource_safety_settlements z ON z.attempt_id=a.id
 LEFT JOIN outbox_events o ON o.attempt_id=a.id AND o.command_kind='EXECUTE'`

const opsOutbox = `SELECT u.plan_key,JSON_OBJECT('unit_id',u.id,'attempt_id',u.current_attempt_id,'message_id',o.message_id,
 'state',o.status,'claim_generation',o.claim_generation,'retry_count',o.retry_count,
 'lease_until_utc',o.lease_until,'next_attempt_at_utc',o.next_attempt_at,'available_at_utc',o.available_at)
 FROM (SELECT id,plan_key,current_attempt_id FROM execution_units
 WHERE job_id=? AND plan_key>? ORDER BY plan_key LIMIT ?) u
 LEFT JOIN outbox_events o ON o.attempt_id=u.current_attempt_id AND o.command_kind='EXECUTE' ORDER BY u.plan_key`

const opsSession = `SELECT JSON_OBJECT('executor_id',n.id,'epoch',n.session_epoch,
 'lease_until_utc',n.lease_until,'lease_live',n.lease_until>UTC_TIMESTAMP(6) AND NOT b.retired,
 'retired',b.retired,'current_registration',g.executor_id IS NOT NULL)
 FROM executor_nodes n JOIN executor_bindings b ON b.executor_id=n.id
 LEFT JOIN executor_registrations g ON g.executor_id=n.id AND g.session_epoch=n.session_epoch WHERE n.id=?`

const opsResource = `SELECT JSON_OBJECT('resource_id',r.id,'state',r.state,'health',r.health,
 'executor_id',r.executor_id,'environment_run_id',e.id,'job_id',e.job_id,'environment_state',e.status,
 'lease_until_utc',r.lease_until,'lease_live',r.lease_until>UTC_TIMESTAMP(6),'attempt_id',a.id,
 'attempt_state',a.status,'attempt_epoch',a.executor_session_epoch,
 'result_accepted',t.attempt_id IS NOT NULL,'t10_decision',s.decision,
 'expired_while_quarantined',r.state='QUARANTINED' AND r.lease_until<=UTC_TIMESTAMP(6),
 'resource_settled',z.attempt_id IS NOT NULL)
 FROM environment_resources r LEFT JOIN environment_runs e ON e.id=r.environment_run_id
 LEFT JOIN execution_units u ON u.environment_run_id=e.id AND u.version_ordinal=IF(e.status='HANDOFF',e.current_ordinal-1,e.current_ordinal)
 LEFT JOIN execution_attempts a ON a.id=u.current_attempt_id
 LEFT JOIN execution_reports t ON t.attempt_id=a.id AND t.report_seq=1
 LEFT JOIN execution_safety_evidence s ON s.attempt_id=a.id LEFT JOIN resource_safety_settlements z ON z.attempt_id=a.id
 WHERE r.id=?`

type opsQuery struct {
	query string
	args  []any
	list  bool
	limit int
}

func parseOps(kind, id, status, after, limit string) (opsQuery, error) {
	bad := errOpsQuery
	cursor, err := strconv.ParseInt(after, 10, 64)
	n, limitErr := strconv.Atoi(limit)
	if err != nil || limitErr != nil || cursor < -1 || n < 1 || n > 100 {
		return opsQuery{}, bad
	}
	if kind != "jobs" && status != "" {
		return opsQuery{}, bad
	}
	switch kind {
	case "jobs":
		switch status {
		case "ACCEPTED", "GENERATING", "ACTIVE", "FAILING", "CANCELLING", "COMPLETED", "FAILED", "CANCELLED":
		default:
			return opsQuery{}, bad
		}
		if id != "" {
			return opsQuery{}, bad
		}
		return opsQuery{opsJobs, []any{status, cursor, n + 1}, true, n}, nil
	case "scheduler-waiting":
		if id != "" {
			return opsQuery{}, bad
		}
		return opsQuery{opsWaiting, []any{cursor, n + 1}, true, n}, nil
	case "session", "executor-attempts":
		if !opsExecutorID.MatchString(id) {
			return opsQuery{}, bad
		}
		if kind == "session" {
			return opsQuery{query: opsSession, args: []any{id}}, nil
		}
		return opsQuery{`SELECT a.id,` + opsAttemptFields + opsAttemptTables + ` WHERE a.executor_id=? AND a.id>? ORDER BY a.id LIMIT ?`, []any{id, cursor, n + 1}, true, n}, nil
	}
	key, err := strconv.ParseInt(id, 10, 64)
	if err != nil || key < 1 {
		return opsQuery{}, bad
	}
	switch kind {
	case "environments":
		return opsQuery{opsEnvironments, []any{key, cursor, n + 1}, true, n}, nil
	case "units":
		return opsQuery{opsUnits, []any{key, cursor, n + 1}, true, n}, nil
	case "outbox":
		return opsQuery{opsOutbox, []any{key, cursor, n + 1}, true, n}, nil
	case "attempt":
		return opsQuery{query: `SELECT ` + opsAttemptFields + opsAttemptTables + ` WHERE a.id=?`, args: []any{key}}, nil
	case "resource":
		return opsQuery{query: opsResource, args: []any{key}}, nil
	default:
		return opsQuery{}, bad
	}
}

var errOpsQuery = errors.New("invalid ops query")

type opsReader interface {
	Read(context.Context, opsQuery) (any, error)
}

type sqlOpsReader struct{ db *sql.DB }

func (r sqlOpsReader) Read(ctx context.Context, q opsQuery) (any, error) {
	if !q.list {
		var raw json.RawMessage
		err := r.db.QueryRowContext(ctx, q.query, q.args...).Scan(&raw)
		return raw, err
	}
	rows, err := r.db.QueryContext(ctx, q.query, q.args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := make([]json.RawMessage, 0, q.limit)
	var last int64
	for rows.Next() {
		var key int64
		var raw json.RawMessage
		if err = rows.Scan(&key, &raw); err != nil {
			return nil, err
		}
		if len(items) == q.limit {
			return gin.H{"items": items, "next_after": last}, nil
		}
		items = append(items, raw)
		last = key
	}
	return gin.H{"items": items, "next_after": nil}, rows.Err()
}

func operationsRoute(router *gin.Engine, reader opsReader, token string) {
	secret := sha256.Sum256([]byte(token))
	slots := make(chan struct{}, 2)
	router.GET("/v1/ops/:kind", func(c *gin.Context) {
		bearer, ok := strings.CutPrefix(c.GetHeader("Authorization"), "Bearer ")
		auth := sha256.Sum256([]byte(bearer))
		if !ok || subtle.ConstantTimeCompare(auth[:], secret[:]) != 1 {
			c.Header("WWW-Authenticate", "Bearer")
			c.Status(http.StatusUnauthorized)
			return
		}
		q, err := parseOps(c.Param("kind"), c.Query("id"), c.Query("status"), c.DefaultQuery("after", "-1"), c.DefaultQuery("limit", "50"))
		if err != nil {
			c.Status(http.StatusBadRequest)
			return
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			c.Status(http.StatusTooManyRequests)
			return
		}
		ctx, cancel := context.WithTimeout(c.Request.Context(), 700*time.Millisecond)
		defer cancel()
		page, err := reader.Read(ctx, q)
		if err != nil {
			jobReadError(c, err)
			return
		}
		c.JSON(http.StatusOK, page)
	})
}
