ALTER TABLE outbox_events
 ADD COLUMN retry_count INT NOT NULL DEFAULT 0,
 ADD CONSTRAINT outbox_retry_count_nonnegative CHECK (retry_count >= 0);
