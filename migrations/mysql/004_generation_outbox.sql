CREATE TABLE IF NOT EXISTS outbox_events (
 message_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
 attempt_id BIGINT NOT NULL,
 command_kind VARCHAR(32) NOT NULL,
 envelope JSON NOT NULL,
 status VARCHAR(24) NOT NULL DEFAULT 'PENDING',
 UNIQUE KEY (attempt_id, command_kind),
 KEY ready (status, message_id),
 FOREIGN KEY (attempt_id) REFERENCES execution_attempts(id)
) ENGINE=InnoDB;
