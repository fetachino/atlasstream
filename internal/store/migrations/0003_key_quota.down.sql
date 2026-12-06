DROP INDEX IF EXISTS events_tenant_key_received_idx;

ALTER TABLE events
    DROP COLUMN IF EXISTS api_key_name;
