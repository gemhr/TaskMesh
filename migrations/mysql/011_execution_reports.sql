CREATE TABLE IF NOT EXISTS execution_reports (
 attempt_id BIGINT NOT NULL,
 report_seq BIGINT NOT NULL,
 protocol_version INT NOT NULL,
 launch_id CHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 digest BINARY(32) NOT NULL,
 result_digest BINARY(32) NOT NULL,
 result_body BLOB NOT NULL,
 started_us BIGINT NOT NULL,
 stop_reason VARBINARY(255) NOT NULL,
 accepted_epoch BIGINT NOT NULL,
 original_epoch BIGINT NOT NULL,
 conclusion VARCHAR(24) NOT NULL,
 accepted_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
 PRIMARY KEY (attempt_id,report_seq),
 UNIQUE KEY one_final_report (launch_id),
 FOREIGN KEY (attempt_id) REFERENCES execution_attempts(id)
) ENGINE=InnoDB;
