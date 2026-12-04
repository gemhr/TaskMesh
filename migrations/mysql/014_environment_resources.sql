CREATE TABLE IF NOT EXISTS environment_runs (
 id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
 job_id BIGINT NOT NULL,
 batch_no INT NOT NULL,
 environment_plan_key INT NOT NULL,
 first_plan_key INT NOT NULL,
 version_count INT NOT NULL,
 resource_type VARCHAR(64) NOT NULL,
 capability VARCHAR(64) NOT NULL,
 source VARCHAR(16) NOT NULL,
 status VARCHAR(16) NOT NULL DEFAULT 'PLANNED',
 current_ordinal INT NOT NULL DEFAULT 0,
 next_schedule_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
 UNIQUE KEY environment_plan (job_id,environment_plan_key),
 UNIQUE KEY environment_job (job_id,id),
 KEY environment_batch (job_id,batch_no,first_plan_key),
 KEY environment_due (status,job_id,next_schedule_at,id),
 FOREIGN KEY (job_id,batch_no) REFERENCES job_batches(job_id,batch_no),
 CHECK (version_count>0 AND current_ordinal>=0 AND current_ordinal<version_count),
 CHECK (source IN ('CI','MANUAL'))
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS environment_resources (
 id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
 resource_key VARBINARY(128) NOT NULL UNIQUE,
 resource_type VARCHAR(64) NOT NULL,
 capability VARCHAR(64) NOT NULL,
 executor_id VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 health VARCHAR(16) NOT NULL DEFAULT 'UNKNOWN',
 state VARCHAR(16) NOT NULL DEFAULT 'AVAILABLE',
 fencing_token BIGINT NOT NULL DEFAULT 0,
 environment_run_id BIGINT NULL UNIQUE,
 lease_until DATETIME(6) NULL,
 KEY resource_match (resource_type,capability,health,state,id),
 KEY resource_lease_due (state,lease_until,id),
 FOREIGN KEY (executor_id) REFERENCES executor_nodes(id),
 FOREIGN KEY (environment_run_id) REFERENCES environment_runs(id),
 CHECK (health IN ('HEALTHY','UNHEALTHY','UNKNOWN')),
 CHECK (state IN ('AVAILABLE','OCCUPIED','RELEASING','QUARANTINED')),
 CHECK ((state='AVAILABLE' AND environment_run_id IS NULL AND lease_until IS NULL)
 OR (state<>'AVAILABLE' AND environment_run_id IS NOT NULL AND lease_until IS NOT NULL AND fencing_token>0))
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS resource_leases (
 resource_id BIGINT NOT NULL,
 fencing_token BIGINT NOT NULL,
 environment_run_id BIGINT NOT NULL,
 executor_id VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 session_epoch BIGINT NOT NULL,
 allocated_at DATETIME(6) NOT NULL,
 PRIMARY KEY (resource_id,fencing_token),
 UNIQUE KEY resource_lease_binding (resource_id,fencing_token,executor_id,session_epoch),
 FOREIGN KEY (resource_id) REFERENCES environment_resources(id),
 FOREIGN KEY (environment_run_id) REFERENCES environment_runs(id),
 FOREIGN KEY (executor_id) REFERENCES executor_nodes(id)
) ENGINE=InnoDB;
