CREATE TABLE IF NOT EXISTS controlled_resource_operations (
 attempt_id BIGINT NOT NULL PRIMARY KEY,
 launch_id CHAR(32) NOT NULL,
 started_at DATETIME(6) NOT NULL,
 cleaned_at DATETIME(6) NULL,
 FOREIGN KEY (attempt_id) REFERENCES execution_attempts(id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS resource_safety_settlements (
 attempt_id BIGINT NOT NULL PRIMARY KEY,
 resource_id BIGINT NOT NULL,
 fencing_token BIGINT NOT NULL,
 body BLOB NOT NULL,
 digest BINARY(32) NOT NULL,
 settled_at DATETIME(6) NOT NULL,
 FOREIGN KEY (attempt_id) REFERENCES execution_attempts(id),
 FOREIGN KEY (resource_id,fencing_token) REFERENCES resource_leases(resource_id,fencing_token)
) ENGINE=InnoDB;

