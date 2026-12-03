CREATE TABLE IF NOT EXISTS execution_safety_evidence (
 attempt_id BIGINT PRIMARY KEY,
 evidence_id CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL UNIQUE,
 launch_id CHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL UNIQUE,
 volume_id CHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 original_epoch BIGINT NOT NULL,
 original_instance CHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 accepted_epoch BIGINT NOT NULL,
 version TINYINT NOT NULL,
 kind VARCHAR(24) NOT NULL,
 decision VARCHAR(24) NOT NULL,
 body BLOB NOT NULL,
 digest BINARY(32) NOT NULL,
 accepted_at DATETIME(6) NOT NULL,
 decided_at DATETIME(6) NULL,
 FOREIGN KEY (attempt_id) REFERENCES execution_attempts(id)
) ENGINE=InnoDB;

CREATE INDEX lifecycle_job_status ON jobs(status,id);

