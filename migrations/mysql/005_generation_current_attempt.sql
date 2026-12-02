-- 确保当前 Attempt 属于同一个执行单元，迁移入口允许重复执行。
SET @taskmesh_current_attempt_ddl = IF(
    EXISTS (
        SELECT 1 FROM information_schema.TABLE_CONSTRAINTS
        WHERE CONSTRAINT_SCHEMA = DATABASE() AND TABLE_NAME = 'execution_units'
          AND CONSTRAINT_NAME = 'fk_execution_units_current_attempt' AND CONSTRAINT_TYPE = 'FOREIGN KEY'
    ),
    'DO 0',
    'ALTER TABLE execution_units ADD CONSTRAINT fk_execution_units_current_attempt FOREIGN KEY (id, current_attempt_id) REFERENCES execution_attempts (execution_unit_id, id)'
);
PREPARE taskmesh_current_attempt_stmt FROM @taskmesh_current_attempt_ddl;
EXECUTE taskmesh_current_attempt_stmt;
DEALLOCATE PREPARE taskmesh_current_attempt_stmt;
