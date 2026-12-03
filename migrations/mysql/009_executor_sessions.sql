CREATE TABLE IF NOT EXISTS executor_bindings (
 executor_id VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
 volume_id CHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL UNIQUE,
 retired BOOLEAN NOT NULL DEFAULT FALSE,
 FOREIGN KEY (executor_id) REFERENCES executor_nodes(id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS executor_registrations (
 executor_id VARCHAR(128) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 instance_id CHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 session_epoch BIGINT NOT NULL,
 credential_hash BINARY(32) NOT NULL,
 PRIMARY KEY (executor_id,instance_id),
 UNIQUE KEY executor_registration_epoch (executor_id,session_epoch),
 FOREIGN KEY (executor_id) REFERENCES executor_bindings(executor_id)
) ENGINE=InnoDB;
