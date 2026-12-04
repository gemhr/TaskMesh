ALTER TABLE outbox_events
 ADD COLUMN resource_dispatch BOOLEAN GENERATED ALWAYS AS (JSON_CONTAINS_PATH(envelope,'one','$.resource_id')) STORED,
 ADD KEY outbox_resource_due (resource_dispatch,available_at,message_id);

