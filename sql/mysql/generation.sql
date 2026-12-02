-- name: InsertGenerationUnit :execlastid
INSERT INTO execution_units (job_id, batch_no, plan_key) VALUES (?, ?, ?);

-- name: InsertGenerationAttempt :execlastid
INSERT INTO execution_attempts (execution_unit_id, attempt_no, executor_id, executor_session_epoch)
VALUES (?, 1, ?, ?);

-- name: AssignGenerationAttempt :execrows
UPDATE execution_units SET current_attempt_id = ?, status = 'DISPATCHED'
WHERE execution_units.id = ? AND current_attempt_id IS NULL
AND EXISTS (SELECT 1 FROM execution_attempts
 WHERE execution_attempts.id = sqlc.arg(assigned_attempt) AND execution_attempts.execution_unit_id = execution_units.id);

-- name: InsertGenerationOutbox :exec
INSERT INTO outbox_events (message_id, attempt_id, command_kind, envelope) VALUES (?, ?, 'EXECUTE', ?);

-- name: LookupGenerationUnits :many
SELECT plan_key, id FROM execution_units
WHERE job_id = ? AND batch_no = ? AND plan_key >= sqlc.arg(first_key) AND plan_key < sqlc.arg(end_key);

-- name: LookupGenerationAttempts :many
SELECT u.plan_key, a.execution_unit_id, a.id
FROM execution_units u JOIN execution_attempts a ON a.execution_unit_id = u.id
WHERE u.job_id = ? AND u.batch_no = ? AND u.plan_key >= sqlc.arg(first_key) AND u.plan_key < sqlc.arg(end_key)
AND a.attempt_no = 1 AND a.executor_id = ? AND a.executor_session_epoch = ?;
