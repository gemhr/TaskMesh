CREATE TABLE IF NOT EXISTS execution_receipts (
 message_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
 attempt_id BIGINT NOT NULL UNIQUE,
 volume_id CHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 journal_seq BIGINT NOT NULL,
 body_digest BINARY(32) NOT NULL,
 registered_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
 UNIQUE KEY receipt_volume_sequence (volume_id,journal_seq),
 FOREIGN KEY (message_id) REFERENCES outbox_events(message_id),
 FOREIGN KEY (attempt_id) REFERENCES execution_attempts(id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS execution_start_grants (
 attempt_id BIGINT NOT NULL PRIMARY KEY,
 request_id CHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 launch_id CHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL UNIQUE,
 expires_at DATETIME(6) NOT NULL,
 FOREIGN KEY (attempt_id) REFERENCES execution_attempts(id)
) ENGINE=InnoDB;
