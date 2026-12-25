CREATE TABLE IF NOT EXISTS ci_admission_events (
 id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
 environment_run_id BIGINT NOT NULL,
 actor VARCHAR(96) NOT NULL,
 operation_id VARCHAR(96) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 paused BOOLEAN NOT NULL,
 created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
 UNIQUE KEY admission_operation(environment_run_id,operation_id),
 KEY admission_current(environment_run_id,id),
 FOREIGN KEY (environment_run_id) REFERENCES environment_runs(id)
) ENGINE=InnoDB;
