CREATE TABLE IF NOT EXISTS version_gate_decisions (
 environment_run_id BIGINT NOT NULL,
 predecessor_ordinal INT NOT NULL,
 attempt_id BIGINT NOT NULL UNIQUE,
 decision VARCHAR(12) NOT NULL,
 reason VARCHAR(32) NOT NULL,
 decided_at DATETIME(6) NOT NULL,
 PRIMARY KEY (environment_run_id,predecessor_ordinal),
 FOREIGN KEY (environment_run_id) REFERENCES environment_runs(id),
 FOREIGN KEY (attempt_id) REFERENCES execution_attempts(id),
 CHECK (decision IN ('CONTINUE','STOP'))
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS case_executions (
 execution_unit_id BIGINT NOT NULL,
 case_ordinal INT NOT NULL,
 state VARCHAR(12) NOT NULL DEFAULT 'PLANNED',
 outcome VARCHAR(8) NULL,
 reason VARCHAR(32) NULL,
 PRIMARY KEY (execution_unit_id,case_ordinal),
 FOREIGN KEY (execution_unit_id) REFERENCES execution_units(id),
 CHECK (state IN ('PLANNED','RECORDED','NOT_RUN','INCOMPLETE'))
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS case_result_history (
 attempt_id BIGINT NOT NULL,
 execution_unit_id BIGINT NOT NULL,
 case_ordinal INT NOT NULL,
 outcome VARCHAR(8) NOT NULL,
 PRIMARY KEY(attempt_id,case_ordinal),
 FOREIGN KEY(execution_unit_id,attempt_id) REFERENCES execution_attempts(execution_unit_id,id),
 FOREIGN KEY(execution_unit_id,case_ordinal) REFERENCES case_executions(execution_unit_id,case_ordinal),
 CHECK(outcome IN ('PASS','FAIL','SKIPPED'))
) ENGINE=InnoDB;

