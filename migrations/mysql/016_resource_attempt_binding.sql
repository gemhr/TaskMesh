ALTER TABLE execution_attempts
 ADD COLUMN resource_id BIGINT NULL,
 ADD COLUMN resource_fencing_token BIGINT NULL,
 ADD CONSTRAINT ck_attempt_resource CHECK ((resource_id IS NULL)=(resource_fencing_token IS NULL)),
 ADD CONSTRAINT fk_attempt_resource_lease FOREIGN KEY (resource_id,resource_fencing_token,executor_id,executor_session_epoch)
 REFERENCES resource_leases(resource_id,fencing_token,executor_id,session_epoch);
