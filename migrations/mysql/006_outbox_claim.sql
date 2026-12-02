ALTER TABLE outbox_events
 ADD COLUMN owner VARBINARY(128) NULL,
 ADD COLUMN claim_generation BIGINT NOT NULL DEFAULT 0,
 ADD COLUMN lease_until DATETIME(6) NULL,
 ADD COLUMN next_attempt_at DATETIME(6) NOT NULL DEFAULT '1970-01-01 00:00:00.000000',
 ADD COLUMN available_at DATETIME(6) GENERATED ALWAYS AS
   (CASE status WHEN 'PENDING' THEN next_attempt_at WHEN 'CLAIMED' THEN lease_until END) STORED,
 DROP INDEX ready,
 ADD INDEX outbox_due (available_at, message_id),
 ADD CONSTRAINT outbox_claim_fields CHECK (
   (status = 'CLAIMED' AND owner IS NOT NULL AND lease_until IS NOT NULL AND claim_generation > 0)
   OR (status <> 'CLAIMED' AND owner IS NULL AND lease_until IS NULL)
 );
