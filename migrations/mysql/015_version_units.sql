ALTER TABLE execution_units
 ADD COLUMN environment_run_id BIGINT NULL,
 ADD COLUMN version_ordinal INT NULL,
 ADD CONSTRAINT fk_unit_environment FOREIGN KEY (job_id,environment_run_id) REFERENCES environment_runs(job_id,id),
 ADD UNIQUE KEY environment_version (environment_run_id,version_ordinal),
 ADD CONSTRAINT ck_unit_environment CHECK (
 (kind='INDEPENDENT' AND environment_run_id IS NULL AND version_ordinal IS NULL) OR
 (kind='VERSION' AND environment_run_id IS NOT NULL AND version_ordinal IS NOT NULL AND version_ordinal>=0));
