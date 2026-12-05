CREATE TABLE IF NOT EXISTS archived_case_result_history (
 attempt_id BIGINT NOT NULL,
 execution_unit_id BIGINT NOT NULL,
 case_ordinal INT NOT NULL,
 outcome VARCHAR(8) NOT NULL,
 PRIMARY KEY(attempt_id,case_ordinal),
 FOREIGN KEY(execution_unit_id,attempt_id) REFERENCES execution_attempts(execution_unit_id,id),
 FOREIGN KEY(execution_unit_id,case_ordinal) REFERENCES case_executions(execution_unit_id,case_ordinal),
 CHECK(outcome IN ('PASS','FAIL','SKIPPED'))
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS case_history_archive_checkpoint (
 singleton TINYINT PRIMARY KEY CHECK(singleton=1),
 after_attempt_id BIGINT NOT NULL,
 through_attempt_id BIGINT NOT NULL
) ENGINE=InnoDB;

INSERT INTO case_history_archive_checkpoint(singleton,after_attempt_id,through_attempt_id)
 VALUES (1,0,0) ON DUPLICATE KEY UPDATE singleton=1;
