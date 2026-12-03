CREATE TABLE IF NOT EXISTS job_stops (
 job_id BIGINT PRIMARY KEY,
 request_id VARBINARY(128) NOT NULL,
 version BIGINT NOT NULL DEFAULT 1,
 source VARCHAR(16) NOT NULL,
 reason VARCHAR(255) NOT NULL,
 accepted_at DATETIME(6) NOT NULL,
 scope_closed BOOLEAN NOT NULL,
 sweep_after BIGINT NOT NULL DEFAULT -1,
 sweep_done BOOLEAN NOT NULL DEFAULT FALSE,
 KEY job_stop_sweep (sweep_done,job_id),
 FOREIGN KEY (job_id) REFERENCES jobs(id)
) ENGINE=InnoDB;
