-- name: InsertBenchUnit :exec
INSERT INTO wp3_unit (id, manifest_id, plan_digest) VALUES (?, ?, ?);

-- name: InsertBenchAttempt :exec
INSERT INTO wp3_attempt (id, unit_id, attempt_no, executor_id, session_epoch) VALUES (?, ?, ?, ?, ?);

-- name: InsertBenchCommand :exec
INSERT INTO wp3_command (message_id, attempt_id, command_kind, envelope) VALUES (?, ?, ?, ?);
