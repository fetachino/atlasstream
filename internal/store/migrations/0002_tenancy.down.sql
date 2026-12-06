DROP INDEX IF EXISTS dead_letters_tenant_created_idx;
ALTER TABLE dead_letters DROP COLUMN IF EXISTS tenant_id;
DROP INDEX IF EXISTS events_tenant_type_idx;
DROP INDEX IF EXISTS events_tenant_status_idx;
DROP INDEX IF EXISTS events_tenant_occurred_idx;
ALTER TABLE events DROP COLUMN IF EXISTS tenant_id;
DROP TABLE IF EXISTS tenants;
