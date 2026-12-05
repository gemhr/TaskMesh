ALTER TABLE environment_runs
 ADD COLUMN base_priority TINYINT NULL,
 ADD COLUMN candidate_resource_ids JSON NULL,
 ADD COLUMN resource_wait_started_at DATETIME(6) NULL,
 ADD COLUMN legacy_policy_at DATETIME(6) NULL,
 ADD COLUMN last_schedule_at DATETIME(6) NULL,
 ADD COLUMN last_schedule_outcome VARCHAR(24) NULL,
 ADD KEY environment_wait_ops (status,id),
 ADD KEY environment_priority_due (status,base_priority,next_schedule_at,id),
 ADD CHECK (base_priority IS NULL OR base_priority BETWEEN 0 AND 2),
 ADD CHECK (candidate_resource_ids IS NULL OR
   (JSON_TYPE(candidate_resource_ids)='ARRAY' AND JSON_LENGTH(candidate_resource_ids) BETWEEN 1 AND 16));
