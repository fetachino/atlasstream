-- Associate each API-ingested event with the key that admitted it. This makes
-- daily quotas per key rather than per tenant; keys are tenant-scoped, so the
-- tenant filter still applies to every count and query.
ALTER TABLE events
    ADD COLUMN api_key_name text NOT NULL DEFAULT '';

CREATE INDEX events_tenant_key_received_idx
    ON events (tenant_id, api_key_name, received_at);
