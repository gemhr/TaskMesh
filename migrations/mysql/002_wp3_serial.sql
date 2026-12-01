CREATE TABLE IF NOT EXISTS wp3_unit (
    id CHAR(8) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
    manifest_id VARCHAR(32) CHARACTER SET ascii NOT NULL,
    plan_digest CHAR(64) CHARACTER SET ascii NOT NULL
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS wp3_attempt (
    id CHAR(8) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
    unit_id CHAR(8) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    attempt_no INT NOT NULL,
    executor_id VARCHAR(32) CHARACTER SET ascii NOT NULL,
    session_epoch BIGINT NOT NULL,
    UNIQUE KEY (unit_id, attempt_no),
    FOREIGN KEY (unit_id) REFERENCES wp3_unit(id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS wp3_command (
    message_id CHAR(8) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
    attempt_id CHAR(8) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    command_kind VARCHAR(16) CHARACTER SET ascii NOT NULL,
    envelope VARBINARY(1280) NOT NULL,
    UNIQUE KEY (attempt_id, command_kind),
    FOREIGN KEY (attempt_id) REFERENCES wp3_attempt(id)
) ENGINE=InnoDB;
