CREATE TABLE IF NOT EXISTS jobs (
 id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
 caller_scope VARBINARY(128) NOT NULL,
 request_key VARBINARY(128) NOT NULL,
 request_digest CHAR(64) NOT NULL,
 status VARCHAR(24) NOT NULL DEFAULT 'ACCEPTED',
 stop_reason VARCHAR(255) NULL,
 generated_at DATETIME(6) NULL,
 UNIQUE KEY (caller_scope, request_key)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS manifests (
 job_id BIGINT NOT NULL PRIMARY KEY,
 digest CHAR(64) NOT NULL,
 snapshot JSON NOT NULL,
 item_count INT NOT NULL,
 batch_size INT NOT NULL,
 FOREIGN KEY (job_id) REFERENCES jobs(id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS job_batches (
 job_id BIGINT NOT NULL,
 batch_no INT NOT NULL,
 range_start INT NOT NULL,
 range_end INT NOT NULL,
 status VARCHAR(24) NOT NULL DEFAULT 'PENDING',
 owner VARCHAR(128) NULL,
 claim_generation BIGINT NOT NULL DEFAULT 0,
 lease_until DATETIME(6) NULL,
 PRIMARY KEY (job_id, batch_no),
 KEY claimable (job_id, status, lease_until, batch_no),
 CHECK (range_start >= 0 AND range_start < range_end),
 FOREIGN KEY (job_id) REFERENCES manifests(job_id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS executor_nodes (
 id VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
 session_epoch BIGINT NOT NULL,
 lease_until DATETIME(6) NOT NULL,
 capabilities VARCHAR(64) NOT NULL
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS execution_units (
 id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
 job_id BIGINT NOT NULL,
 batch_no INT NOT NULL,
 plan_key INT NOT NULL,
 kind VARCHAR(16) NOT NULL DEFAULT 'INDEPENDENT',
 status VARCHAR(24) NOT NULL DEFAULT 'PLANNED',
 current_attempt_id BIGINT NULL,
 UNIQUE KEY (job_id, plan_key),
 FOREIGN KEY (job_id, batch_no) REFERENCES job_batches(job_id, batch_no)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS execution_attempts (
 id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
 execution_unit_id BIGINT NOT NULL,
 attempt_no INT NOT NULL,
 executor_id VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 executor_session_epoch BIGINT NOT NULL,
 status VARCHAR(24) NOT NULL DEFAULT 'ASSIGNED',
 UNIQUE KEY (execution_unit_id, attempt_no),
 UNIQUE KEY (execution_unit_id, id),
 FOREIGN KEY (execution_unit_id) REFERENCES execution_units(id),
 FOREIGN KEY (executor_id) REFERENCES executor_nodes(id)
) ENGINE=InnoDB;


