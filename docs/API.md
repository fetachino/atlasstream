# AtlasStream HTTP API

The API is a JSON-over-HTTP service. It is versioned in the path (`/api/v1`) and
uses a stable envelope for both successful and failed calls. The dashboard consumes
the same endpoints; there is no private dashboard API.

Local base URL: `http://localhost:8080`.

## Conventions

- Send `Content-Type: application/json` on writes.
- Every response has an `X-Request-Id` header. Errors repeat the request ID in the body.
- Successful calls return `{"data": ..., "meta": ...}`; `meta` is omitted when empty.
- Errors return `{"error": {"code": ..., "message": ..., "details": ...}, "request_id": ...}`.
- HTTP status carries the outcome. Do not rely on error prose for control flow.
- Timestamps are RFC 3339 UTC. Coordinates are WGS84 degrees.
- Lists that can grow use a bounded `limit` and an opaque keyset `cursor`.

In `api_key` mode every `/api/v1` route requires a key. Send either
`Authorization: Bearer <key>` or `X-API-Key: <key>`. Missing or unknown keys return
`401` with `WWW-Authenticate: Bearer realm="atlasstream"`. Keys are bound to a tenant;
all event reads, writes, lists, and summaries are scoped to that tenant. Rate limits
and daily quotas are per key. Health, readiness, and metrics endpoints do not require
a key.

When keys are enabled, rate limiting is per key using the policy in the key file.
When authentication is disabled (development only), the default is 200 requests per
second per client IP with a burst of 400. A limited request returns `429` with
`Retry-After`. A daily quota counts events admitted by that key in the rolling 24
hours. Quotas are enforced only for new event IDs; an idempotent retry of an existing
ID is never rejected by quota, and another key in the same tenant has its own count.

### Error codes

| Code | Typical status | Meaning |
| --- | --- | --- |
| `validation_error` | 400 | One or more input fields are invalid; `details` is an array of field errors. |
| `invalid_json` | 400 | The body is malformed or has unknown fields. |
| `invalid_query` / `invalid_cursor` | 400 | A query parameter or pagination cursor is invalid. |
| `payload_too_large` | 413 | The request body exceeds the configured limit. |
| `invalid_id` | 400 | An event path parameter is not a UUID. |
| `unauthorized` | 401 | Missing, malformed, or unknown API key. |
| `rate_limited` | 429 | The per-key or per-IP token bucket is empty. |
| `quota_exceeded` | 429 | The key’s daily event quota is exhausted; `details` reports `limit`, `used`, and `window`. |
| `not_found` | 404 | The route or event does not exist in the caller’s tenant. |
| `id_conflict` | 409 | The UUID exists with different event content. |
| `publish_unavailable` | 503 | The event is stored but could not be published; retry the request. |
| `database_unavailable` | 503 | A failure-lab database fault is active. |
| `not_ready` | 503 | A dependency failed its readiness probe. |
| `internal_error` | 500 | Unexpected server error; the request ID identifies the log line. |

## Authentication and tenancy

Generate a key with the server binary:

```bash
./bin/atlasstream keygen local default
```

The command prints `{"token":"atlas_...","key":{...}}`. Give the `token` to the
client and place only the `key` object in the JSON keys file:

```json
{
  "keys": [
    {
      "name": "local",
      "tenant": "default",
      "sha256": "…64 lowercase hex characters…",
      "rate_limit": 20,
      "rate_burst": 40,
      "daily_event_quota": 10000
    }
  ]
}
```

Then start the API with `ATLAS_AUTH_MODE=api_key` and
`ATLAS_AUTH_KEYS_FILE=/path/to/keys.json` (or the compose host-path variable).
The token is shown once; only its SHA-256 digest is stored. Keys are read at
startup, so rotation requires a rolling restart. `daily_event_quota` is optional;
`0` disables it.

Tenant IDs must match `^[a-z0-9][a-z0-9_-]{1,63}$`. A request cannot read or list
another tenant’s events: a known event ID from another tenant returns `404`. Event
IDs are globally unique in this schema, so reusing another tenant’s UUID returns
`409 id_conflict` rather than creating a second event. The API does not expose a
tenant-management endpoint; provision keys and tenant identifiers together as a
deployment secret.

## Health and operations

### `GET /health`

Liveness only. Always returns `200` while the process is serving requests.

```bash
curl -sS http://localhost:8080/health
```

### `GET /ready`

Checks PostgreSQL and, when the engine is attached, the durable JetStream consumer.
Returns `200` when both are ready and `503` otherwise. During the failure lab's
`db_unavailable` mode the database check reports `fault-injected`.

### `GET /metrics`

Prometheus exposition format. Enabled unless `ATLAS_METRICS_ENABLED=false`.

### `GET /api/v1/system/overview`

Small operational snapshot for the dashboard: version, environment, uptime, durable
status counts, worker configuration, consumer backlog, and whether the failure lab is enabled.

## Event lifecycle

An accepted event moves through `accepted` → `processing` → `processed`. A failed
attempt returns it to `failed` for redelivery; after the configured attempts are
exhausted it becomes `dead_lettered`. `processed` and `dead_lettered` are terminal
for normal processing. The admin replay endpoint can re-open stored events.

The `impact_radius_m` value is derived from type and severity: the type's nominal
radius at severity 3 scales linearly with severity and is clamped to 50–5000 m.

## Create an event

### `POST /api/v1/events`

Returns `202 Accepted` when a new event is stored and published, or `200 OK` when
the request matches an existing event (idempotent submission). The `meta` object
reports `created` and `duplicate`.

| Field | Type | Required | Notes |
| --- | --- | --- | --- |
| `id` | UUID string | no | Generated when omitted. Reusing an ID with different content returns 409. |
| `type` | string | yes | See event types below. |
| `source` | string | yes | 2–64 lowercase letters, digits, `.`, `-`, `_`. |
| `severity` | integer | yes | 1–5. |
| `description` | string | yes | 3–1000 characters after trimming. |
| `latitude` | number | yes | −90–90. |
| `longitude` | number | yes | −180–180. |
| `occurred_at` | RFC 3339 | no | Defaults to receipt time. Up to 90 days old, at most 5 minutes in the future. |
| `attributes` | object | no | At most 16 keys matching `[a-z0-9_]{1,32}`; each value at most 1 KiB; total at most 4 KiB. |

Event types: `road_closure`, `transit_delay`, `power_outage`, `severe_weather`,
`accessibility_obstruction`, `infrastructure_maintenance`, `emergency_disruption`.

```bash
curl -sS -X POST http://localhost:8080/api/v1/events \
  -H 'Content-Type: application/json' \
  -d '{
    "type": "road_closure",
    "source": "public-works",
    "severity": 4,
    "description": "Westbound lanes closed near Fremont Bridge for emergency repairs",
    "latitude": 47.6475,
    "longitude": -122.3503,
    "attributes": {"closure_reason": "water_main", "lanes": 2}
  }'
```

Response (202):

```json
{
  "data": {
    "id": "37f6f54d-1c11-4f0d-9f1b-3b3bcf19a4b4",
    "tenant_id": "default",
    "type": "road_closure",
    "source": "public-works",
    "severity": 4,
    "description": "Westbound lanes closed near Fremont Bridge for emergency repairs",
    "location": {"latitude": 47.6475, "longitude": -122.3503},
    "occurred_at": "2026-01-01T12:00:00Z",
    "received_at": "2026-01-01T12:00:00Z",
    "status": "accepted",
    "attempts": 0,
    "impact_radius_m": 333,
    "attributes": {"closure_reason": "water_main", "lanes": 2},
    "created_at": "2026-01-01T12:00:00Z",
    "updated_at": "2026-01-01T12:00:00Z"
  },
  "meta": {"created": true, "duplicate": false}
}
```

If the broker publish fails after the database write, the API returns `503` with
`publish_unavailable` and an `event_id`. The event remains durably stored and is
republished by the reconciler, so clients should retry with the same ID rather than
creating a new event. A retry with identical content returns 200 and `duplicate: true`.
When `occurred_at` is omitted, the server-assigned receipt time is not treated as
conflicting content on a same-ID retry; an explicitly supplied `occurred_at` is
compared as part of the event content.

## List events

### `GET /api/v1/events`

Returns a filtered, keyset-paginated list. Each item is an event plus
`affected_areas` and `affected_asset_count` computed from PostGIS enrichment.

| Query | Meaning |
| --- | --- |
| `types` | Comma-separated event types. |
| `status` | Comma-separated lifecycle states. |
| `source` | Exact source match. |
| `min_severity` | 1–5. |
| `since`, `until` | RFC 3339 occurrence bounds. |
| `bbox` | `minLon,minLat,maxLon,maxLat`; intersects the event's impact area. |
| `neighborhood_id` | Only events whose enrichment touches this neighborhood. |
| `limit` | 1–200, default 50. |
| `cursor` | `meta.next_cursor` from the previous page. |

```bash
curl -sS 'http://localhost:8080/api/v1/events?types=road_closure,power_outage&min_severity=4&limit=20'
```

If more rows exist, `meta.next_cursor` is present. Pass it unchanged:

```bash
curl -sS 'http://localhost:8080/api/v1/events?limit=20&cursor=PASTE_CURSOR'
```

## Get one event

### `GET /api/v1/events/{id}`

Returns the event fields plus an `enrichment` object with the neighborhoods and
point assets inside its impact radius. An accepted event that has not been processed
yet has empty enrichment arrays.

```bash
curl -sS http://localhost:8080/api/v1/events/37f6f54d-1c11-4f0d-9f1b-3b3bcf19a4b4
```

## Nearby events

### `GET /api/v1/events/nearby?lat=...&lon=...`

Returns processed events within a radius, ordered by distance then most recent.
`radius_m` defaults to 1000 and accepts 25–50000; `limit` accepts 1–200.
Each result is `{"event": {...}, "distance_m": ...}`.

```bash
curl -sS 'http://localhost:8080/api/v1/events/nearby?lat=47.6062&lon=-122.3321&radius_m=1500'
```

## Affected areas

### `GET /api/v1/areas/affected`

Ranks neighborhoods by recent disruption pressure. `window` is a Go duration
such as `24h` (default 24h, maximum 720h), `min_severity` is 1–5, and `limit`
is 1–200. The score weights critical events and events whose center falls inside
the neighborhood. The boundary is a GeoJSON geometry.

```bash
curl -sS 'http://localhost:8080/api/v1/areas/affected?window=24h&min_severity=2&limit=10'
```

## Reference neighborhoods

### `GET /api/v1/neighborhoods`

Returns every reference polygon used for spatial enrichment, ordered by name.

## Metrics summary

### `GET /api/v1/metrics/summary`

Database-backed rollup for the dashboard: status counts, counts by type and
severity, processing latency percentiles, 30-minute throughput buckets, dead-letter
total, and top affected areas. `window` accepts a Go duration, default 24h.

```bash
curl -sS 'http://localhost:8080/api/v1/metrics/summary?window=6h'
```

## Admin replay

### `POST /api/v1/admin/replay`

Enabled only when `ATLAS_ADMIN_TOKEN` is set. Requires
`Authorization: Bearer <token>`. Selects processed, failed, or dead-lettered events, clears
their enrichment in a transaction, and republishes them through the normal pipeline.
Empty selectors match recent replayable events up to `limit` (default 100, maximum 1000).

```bash
curl -sS -X POST http://localhost:8080/api/v1/admin/replay \
  -H "Authorization: Bearer $ATLAS_ADMIN_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"event_ids":["37f6f54d-1c11-4f0d-9f1b-3b3bcf19a4b4"]}'
```

The response reports `matched`, `published`, and `failed`. Replay is not a way to
edit an event: the stored canonical event is republished unchanged.

## Failure laboratory

The failure-lab control plane is available only when explicitly enabled and is
documented separately in [failure-lab.md](failure-lab.md). It is never enabled by
the compose defaults.
