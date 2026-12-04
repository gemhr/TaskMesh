CREATE OR REPLACE VIEW dispatchable_resource_attempts AS
SELECT a.id AS attempt_id
FROM execution_attempts a
JOIN execution_units u ON u.id=a.execution_unit_id AND u.kind='VERSION' AND u.current_attempt_id=a.id
JOIN environment_runs e ON e.id=u.environment_run_id AND e.job_id=u.job_id AND e.current_ordinal=u.version_ordinal AND e.status='ACTIVE'
JOIN environment_resources r ON r.id=a.resource_id AND r.environment_run_id=e.id AND r.fencing_token=a.resource_fencing_token
 AND r.executor_id=a.executor_id AND r.state='OCCUPIED' AND r.health='HEALTHY'
 AND r.lease_until>TIMESTAMPADD(MICROSECOND,MICROSECOND(CURRENT_TIMESTAMP(6)),UTC_TIMESTAMP());

