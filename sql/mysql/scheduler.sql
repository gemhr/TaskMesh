-- name: SchedulerJobs :many
SELECT DISTINCT e.job_id FROM environment_runs e FORCE INDEX(environment_due)
JOIN jobs j ON j.id=e.job_id
WHERE e.status IN ('PLANNED','HANDOFF') AND e.job_id>? AND j.stop_reason IS NULL
 AND j.status IN ('GENERATING','ACTIVE')
 AND e.next_schedule_at<=TIMESTAMPADD(MICROSECOND, MICROSECOND(CURRENT_TIMESTAMP(6)), UTC_TIMESTAMP())
ORDER BY e.job_id LIMIT 16;

-- name: SchedulerEnvironment :one
SELECT e.id,e.resource_type,e.capability,e.current_ordinal,e.status FROM environment_runs e FORCE INDEX(environment_due)
JOIN job_batches b ON b.job_id=e.job_id AND b.batch_no=e.batch_no
WHERE e.status IN ('PLANNED','HANDOFF') AND e.job_id=? AND e.next_schedule_at<=TIMESTAMPADD(MICROSECOND, MICROSECOND(CURRENT_TIMESTAMP(6)), UTC_TIMESTAMP()) AND b.status='DONE'
ORDER BY e.next_schedule_at,e.id LIMIT 1;

-- name: SchedulerResources :many
SELECT r.id,r.executor_id,n.session_epoch FROM environment_resources r FORCE INDEX(resource_match)
STRAIGHT_JOIN executor_nodes n ON n.id=r.executor_id
JOIN executor_bindings b ON b.executor_id=n.id AND NOT b.retired
JOIN executor_registrations g ON g.executor_id=n.id AND g.session_epoch=n.session_epoch
WHERE r.resource_type=? AND r.capability=? AND r.health='HEALTHY' AND r.state='AVAILABLE'
 AND n.lease_until>TIMESTAMPADD(MICROSECOND, MICROSECOND(CURRENT_TIMESTAMP(6)), UTC_TIMESTAMP())
ORDER BY r.id LIMIT 8;

