CREATE TABLE IF NOT EXISTS outbox_publish_observations (
 message_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 claim_generation BIGINT NOT NULL,
 owner VARBINARY(128) NOT NULL,
 outcome VARCHAR(24) NOT NULL,
 return_code SMALLINT UNSIGNED NOT NULL DEFAULT 0,
 reason VARCHAR(64) NOT NULL,
 decision VARCHAR(24) NOT NULL,
 recorded_at DATETIME(6) NOT NULL,
 PRIMARY KEY (message_id,claim_generation),
 CONSTRAINT fk_outbox_observation_event FOREIGN KEY (message_id) REFERENCES outbox_events(message_id)
) ENGINE=InnoDB;
