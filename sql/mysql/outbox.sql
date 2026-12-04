-- name: ScanDueOutbox :many
SELECT o.message_id, j.id AS job_id, u.id AS unit_id, n.id AS node_id, a.id AS attempt_id
FROM outbox_events o FORCE INDEX (outbox_due)
STRAIGHT_JOIN execution_attempts a ON a.id=o.attempt_id
STRAIGHT_JOIN execution_units u ON u.id=a.execution_unit_id
STRAIGHT_JOIN jobs j ON j.id=u.job_id
STRAIGHT_JOIN executor_nodes n ON n.id=a.executor_id
WHERE o.available_at <= TIMESTAMPADD(MICROSECOND, MICROSECOND(CURRENT_TIMESTAMP(6)), UTC_TIMESTAMP())
 AND o.command_kind='EXECUTE' AND a.status='ASSIGNED'
 AND u.current_attempt_id=a.id AND u.status='DISPATCHED' AND u.kind='INDEPENDENT'
 AND j.stop_reason IS NULL AND j.status IN ('GENERATING','ACTIVE')
 AND n.session_epoch=a.executor_session_epoch AND n.lease_until>TIMESTAMPADD(MICROSECOND, MICROSECOND(CURRENT_TIMESTAMP(6)), UTC_TIMESTAMP())

ORDER BY o.available_at, o.message_id LIMIT ?;

-- name: ScanDueResourceOutbox :many
SELECT o.message_id, j.id AS job_id, u.id AS unit_id, n.id AS node_id, a.id AS attempt_id
FROM outbox_events o FORCE INDEX (outbox_resource_due)
STRAIGHT_JOIN execution_attempts a ON a.id=o.attempt_id
STRAIGHT_JOIN execution_units u ON u.id=a.execution_unit_id
STRAIGHT_JOIN jobs j ON j.id=u.job_id
STRAIGHT_JOIN executor_nodes n ON n.id=a.executor_id
WHERE o.resource_dispatch=1 AND o.available_at <= TIMESTAMPADD(MICROSECOND, MICROSECOND(CURRENT_TIMESTAMP(6)), UTC_TIMESTAMP())
 AND o.command_kind='EXECUTE' AND a.status='ASSIGNED'
 AND u.current_attempt_id=a.id AND u.status='DISPATCHED' AND (u.kind='VERSION' AND EXISTS(SELECT 1 FROM dispatchable_resource_attempts ra WHERE ra.attempt_id=a.id))
 AND j.stop_reason IS NULL AND j.status IN ('GENERATING','ACTIVE')
 AND n.session_epoch=a.executor_session_epoch AND n.lease_until>TIMESTAMPADD(MICROSECOND, MICROSECOND(CURRENT_TIMESTAMP(6)), UTC_TIMESTAMP())

ORDER BY o.available_at, o.message_id LIMIT ?;

-- name: ReadOutboxParents :one
SELECT o.message_id, j.id AS job_id, u.id AS unit_id, n.id AS node_id, a.id AS attempt_id
FROM outbox_events o JOIN execution_attempts a ON a.id=o.attempt_id
JOIN execution_units u ON u.id=a.execution_unit_id
JOIN jobs j ON j.id=u.job_id JOIN executor_nodes n ON n.id=a.executor_id
WHERE o.message_id=?;

-- name: LockOutboxJobs :many
SELECT id FROM jobs FORCE INDEX (PRIMARY) WHERE id IN (sqlc.slice('ids')) ORDER BY id FOR SHARE;

-- name: LockOutboxUnits :many
SELECT id FROM execution_units FORCE INDEX (PRIMARY) WHERE id IN (sqlc.slice('ids')) ORDER BY id FOR SHARE;

-- name: LockOutboxNodes :many
SELECT id FROM executor_nodes FORCE INDEX (PRIMARY) WHERE id IN (sqlc.slice('ids')) ORDER BY id FOR SHARE;

-- name: LockOutboxAttempts :many
SELECT id FROM execution_attempts FORCE INDEX (PRIMARY) WHERE id IN (sqlc.slice('ids')) ORDER BY id FOR SHARE;

-- name: LockDueOutbox :many
SELECT o.message_id, o.attempt_id, o.envelope, o.claim_generation,
 u.id AS unit_id, a.executor_id, a.executor_session_epoch,
 m.job_id AS manifest_id, m.digest AS manifest_digest, u.plan_key
FROM outbox_events o FORCE INDEX (PRIMARY)
JOIN execution_attempts a ON a.id=o.attempt_id
JOIN execution_units u ON u.id=a.execution_unit_id
JOIN jobs j ON j.id=u.job_id JOIN manifests m ON m.job_id=u.job_id
JOIN executor_nodes n ON n.id=a.executor_id
WHERE o.message_id IN (sqlc.slice('ids')) AND o.available_at <= TIMESTAMPADD(MICROSECOND, MICROSECOND(CURRENT_TIMESTAMP(6)), UTC_TIMESTAMP())
 AND o.command_kind='EXECUTE' AND a.status='ASSIGNED'
 AND u.current_attempt_id=a.id AND u.status='DISPATCHED' AND (u.kind='INDEPENDENT' OR EXISTS(SELECT 1 FROM dispatchable_resource_attempts ra WHERE ra.attempt_id=a.id))
 AND j.stop_reason IS NULL AND j.status IN ('GENERATING','ACTIVE')
 AND n.session_epoch=a.executor_session_epoch AND n.lease_until>TIMESTAMPADD(MICROSECOND, MICROSECOND(CURRENT_TIMESTAMP(6)), UTC_TIMESTAMP())
ORDER BY o.message_id FOR UPDATE OF o SKIP LOCKED;

-- name: OutboxLeaseDeadline :one
SELECT CAST(TIMESTAMPADD(MICROSECOND, sqlc.arg(lease_us), TIMESTAMPADD(MICROSECOND, MICROSECOND(CURRENT_TIMESTAMP(6)), UTC_TIMESTAMP())) AS CHAR) AS deadline;

-- name: MarkOutboxClaimed :execrows
UPDATE outbox_events SET status='CLAIMED', owner=sqlc.arg(owner),
 claim_generation=claim_generation+1, lease_until=sqlc.arg(lease_deadline)
WHERE message_id IN (sqlc.slice('ids'));

-- name: LockOutboxForResult :one
SELECT status, owner, claim_generation, (lease_until IS NOT NULL AND lease_until>TIMESTAMPADD(MICROSECOND, MICROSECOND(CURRENT_TIMESTAMP(6)), UTC_TIMESTAMP())) AS lease_valid
FROM outbox_events WHERE message_id=? FOR UPDATE;

-- name: ApplyOutboxResult :execrows
UPDATE outbox_events o
JOIN execution_attempts a ON a.id=o.attempt_id
JOIN execution_units u ON u.id=a.execution_unit_id
JOIN jobs j ON j.id=u.job_id JOIN executor_nodes n ON n.id=a.executor_id
SET o.status=sqlc.arg(new_status), o.owner=NULL, o.lease_until=NULL,
 o.next_attempt_at=TIMESTAMPADD(MICROSECOND, sqlc.arg(delay_us), TIMESTAMPADD(MICROSECOND, MICROSECOND(CURRENT_TIMESTAMP(6)), UTC_TIMESTAMP()))
WHERE o.message_id=sqlc.arg(message_id) AND o.status='CLAIMED'
 AND o.owner=sqlc.arg(expected_owner) AND o.claim_generation=sqlc.arg(expected_generation)
 AND o.lease_until>TIMESTAMPADD(MICROSECOND, MICROSECOND(CURRENT_TIMESTAMP(6)), UTC_TIMESTAMP())
 AND o.command_kind='EXECUTE' AND ((a.status='ASSIGNED'
 AND u.current_attempt_id=a.id AND u.status='DISPATCHED' AND (u.kind='INDEPENDENT' OR EXISTS(SELECT 1 FROM dispatchable_resource_attempts ra WHERE ra.attempt_id=a.id))
 AND j.stop_reason IS NULL AND j.status IN ('GENERATING','ACTIVE')
 AND n.session_epoch=a.executor_session_epoch AND n.lease_until>TIMESTAMPADD(MICROSECOND, MICROSECOND(CURRENT_TIMESTAMP(6)), UTC_TIMESTAMP()))
 OR (sqlc.arg(new_status)='PUBLISHED' AND EXISTS (SELECT 1 FROM job_stops s WHERE s.job_id=j.id)));



-- name: ReadOutboxBatchParents :many
SELECT o.message_id, j.id AS job_id, u.id AS unit_id, n.id AS node_id, a.id AS attempt_id
FROM outbox_events o JOIN execution_attempts a ON a.id=o.attempt_id
JOIN execution_units u ON u.id=a.execution_unit_id
JOIN jobs j ON j.id=u.job_id JOIN executor_nodes n ON n.id=a.executor_id
WHERE o.message_id IN (sqlc.slice('ids'));

-- name: LockOutboxBatch :many
SELECT message_id FROM outbox_events FORCE INDEX (PRIMARY)
WHERE message_id IN (sqlc.slice('ids')) ORDER BY message_id FOR UPDATE;
