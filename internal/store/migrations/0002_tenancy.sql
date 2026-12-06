-- Tenant isolation for event records. Reference geography is shared across
-- tenants; every event and dead letter is explicitly owned by one tenant.

CREATE TABLE tenants (
    id         text PRIMARY KEY CHECK (id ~ '^[a-z0-9][a-z0-9_-]{1,63}$'),
    name       text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);

INSERT INTO tenants (id, name) VALUES ('default', 'Default tenant')
ON CONFLICT (id) DO NOTHING;

ALTER TABLE events
    ADD COLUMN tenant_id text NOT NULL DEFAULT 'default'
    REFERENCES tenants(id) ON DELETE RESTRICT;

CREATE INDEX events_tenant_occurred_idx
    ON events (tenant_id, occurred_at DESC, id DESC);
CREATE INDEX events_tenant_status_idx
    ON events (tenant_id, status, received_at DESC);
CREATE INDEX events_tenant_type_idx
    ON events (tenant_id, event_type, occurred_at DESC);

ALTER TABLE dead_letters
    ADD COLUMN tenant_id text NOT NULL DEFAULT 'default'
    REFERENCES tenants(id) ON DELETE RESTRICT;

CREATE INDEX dead_letters_tenant_created_idx
    ON dead_letters (tenant_id, created_at DESC);
