# AtlasStream

**Real-time geospatial event processing for city infrastructure operations.**

AtlasStream ingests road closures, transit delays, power outages, severe weather, accessibility obstructions, maintenance work, and emergency disruptions; processes them through a durable, concurrent Go pipeline; enriches them against PostGIS reference data; and serves the result through a versioned REST API and a MapLibre operations console.

[![CI](https://github.com/fetachino/atlasstream/actions/workflows/ci.yml/badge.svg)](https://github.com/fetachino/atlasstream/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/fetachino/atlasstream?include_prereleases&sort=semver)](https://github.com/fetachino/atlasstream/releases)
[![Go 1.26+](https://img.shields.io/badge/Go-1.26%2B-00ADD8?logo=go&logoColor=white)](https://go.dev/)
[![License: Apache-2.0](https://img.shields.io/badge/License-Apache--2.0-blue.svg)](LICENSE)

![AtlasStream operations console showing the Seattle map, event feed, filters, and pipeline metrics](docs/assets/dashboard-overview.png)

*The operations console: live event markers, spatial area pressure, filters, and pipeline visibility. This screenshot uses the Seattle demo catalog with the optional remote basemap; the default build is offline.*

## Demo

[![AtlasStream demo walkthrough](docs/assets/atlasstream-demo-poster.jpg)](docs/assets/atlasstream-demo.mp4)

[Watch the 87-second walkthrough](docs/assets/atlasstream-demo.mp4) — ingest, durable processing, spatial enrichment, the operations console, key-based access, and the operational evidence. [Chapters, captions, and transcript](docs/demo.md).

## What it does

- **Durable ingestion.** Events are written to PostgreSQL before they are published to NATS JetStream. If the publish fails, a reconciler republishes unpublished rows.
- **Idempotent processing.** A durable pull consumer acknowledges each message only after the enrichment transaction commits. Terminal-state checks make duplicate deliveries safe. The system does not claim impossible exactly-once delivery across two systems.
- **Bounded concurrency.** A fixed worker pool consumes from a bounded in-process queue; a full queue stops fetching instead of growing memory without limit. Per-delivery timeouts, exponential retries, and a dead-letter path are built in.
- **Spatial enrichment.** PostGIS finds neighborhoods and point assets inside each event's impact radius, with GiST indexes and a generated Web Mercator geometry for map queries.
- **A real query API.** Filter by type, status, severity, time, source, neighborhood, or bounding box; paginate with keyset cursors; query nearby events, area pressure, and database-backed operational summaries.
- **Tenant-scoped API keys.** Hashed keys bind callers to tenants, per-key request limits, and optional daily ingest quotas. Missing keys receive a proper `401`; cross-tenant reads return `404`.
- **Separate API and worker roles.** `ATLAS_ROLE` scales request handling and processing independently. A two-replica active-active Compose override and Kubernetes manifests are included.
- **Operations built in.** Optional TLS, retention/cleanup, PostgreSQL backup and restore scripts, down migrations, health/readiness, Prometheus alerts, Grafana, and a live National Weather Service connector.
- **An operations dashboard.** A responsive dark interface built with TypeScript, Vite, and MapLibre GL, consuming the public API rather than a private data path, with an API-key dialog and an offline basemap by default.
- **Evidence, not vibes.** Race-tested unit and integration suites, tenant/quota/HA tests, a reproducible load generator, failover measurements, backups-restore verification, and an honest account of what has not been measured.

## Architecture

```mermaid
flowchart LR
  producers["Event producers<br/>and load generator"] -->|"POST /api/v1/events<br/>API key"| edge["Caddy / ingress<br/>entry point"]
  web["MapLibre dashboard"] -->|"REST queries<br/>API key"| edge
  edge --> api1["API replica A"]
  edge --> api2["API replica B"]
  api1 -->|"validate, insert,<br/>mark unpublished"| pg[("PostgreSQL 16<br/>+ PostGIS 3.4")]
  api2 --> pg
  api1 -->|publish events.raw.*| nats[("NATS JetStream<br/>ATLAS_EVENTS")]
  api2 --> nats
  worker1["Worker replica A<br/>bounded pool"] -->|durable pull| nats
  worker2["Worker replica B<br/>bounded pool"] --> nats
  worker1 -->|"claim + enrich + complete"| pg
  worker2 -->|"claim + enrich + complete"| pg
  worker1 -->|ack after commit| nats
  worker2 -->|ack after commit| nats
  worker1 -->|"attempts exhausted"| dlq[("ATLAS_DEAD_LETTERS")]
  nws["NWS alerts connector"] -->|"tenant-scoped insert"| pg
  nws -->|publish| nats
  reconciler["Outbox reconciler<br/>advisory-lock leader"] -->|republish| nats
  reconciler --> pg
  retention["Retention job<br/>advisory-lock leader"] -->|delete terminal rows| pg
  api1 -->|/metrics| prom["Prometheus + Grafana"]
  worker1 -. OTLP traces .-> otel["OpenTelemetry collector"]
```

**Ingest path.** The API authenticates and resolves the caller's tenant, validates the request, inserts the event with `published_at = NULL`, then publishes the canonical event to `events.raw.<type>`. The stream uses a message ID for broker-side deduplication. If the publish fails after the insert, the event is still durable and the reconciler publishes it later.

**Process path.** The durable `atlas-processor` consumer pulls messages into each worker's bounded queue. A worker claims an event in PostgreSQL, calculates its affected neighborhoods and assets, marks it processed, and only then acknowledges the message. A failed attempt records the error and returns a delayed negative acknowledgement with exponential backoff. After the configured attempts, the event is dead-lettered to PostgreSQL and `ATLAS_DEAD_LETTERS`. Multiple worker replicas share the consumer; the database's terminal-state check makes duplicate claims safe.

**Query path.** The dashboard calls the same `/api/v1` endpoints available to any client. Every store query is tenant-scoped. Spatial filters operate on indexed `geometry` columns; list endpoints use keyset pagination rather than offsets.

**Coordination path.** The outbox reconciler and retention job each take a PostgreSQL advisory lock, so only one replica runs a given pass at a time. API and worker processes keep no durable request or session state; PostgreSQL and JetStream are the durable boundary. Per-process state (rate-limit buckets, failure-lab state, the in-flight queue) is intentionally ephemeral.

### Delivery semantics

AtlasStream is **at-least-once with idempotent effects**, not exactly-once. The pieces that make that safe:

- JetStream message deduplication uses a stable event ID and a configurable duplicate window.
- `BeginProcessing` rejects re-processing of terminal events, so a redelivery cannot duplicate enrichment rows.
- A worker acknowledges only after the database transaction commits. A crash after the commit and before the ack causes a redelivery, which is acknowledged without changing the result.
- A duplicate HTTP submission with the same ID and identical content returns `200 duplicate:true`; a different payload for an existing ID returns `409 id_conflict`.
- Admin replay intentionally reopens events; it is an operator action, not normal delivery.

Exactly-once delivery across JetStream and PostgreSQL is not claimed. The observable guarantee is that a committed event is not enriched twice by normal processing, and every accepted event is eventually published.

The API returns `202` when a new event is stored and published, and `200` for an idempotent duplicate. A `503 publish_unavailable` still means the event is stored; clients should retry with the same event ID.

## Quick start

### Prerequisites

- Docker Desktop with Docker Compose v2
- Go 1.26 or newer
- Node.js 20+ and npm (only for running the dashboard outside Docker)

### Full local stack

```bash
git clone https://github.com/fetachino/atlasstream.git
cd atlasstream
cp .env.example .env
docker compose --profile dashboard up -d --build
go run ./cmd/seed
```

Open **http://localhost:3000**. The API is at **http://localhost:8080**. The quick-start stack requires API keys; `deploy/auth/keys.example.json` contains the public local-only token `atlas_replace_me`. Enter that token in the dashboard’s **Connect to AtlasStream** dialog.

The seed command publishes 72 Seattle-area events. They may appear as `accepted` briefly while the reconciler and worker pool process them. To verify:

```bash
curl -sS http://localhost:8080/ready
curl -sS -H 'Authorization: Bearer atlas_replace_me' \
  'http://localhost:8080/api/v1/metrics/summary?window=24h' | head -c 500
```

To stop the stack:

```bash
docker compose --profile dashboard down
```

If the default ports are occupied, set `API_PORT`, `WEB_PORT`, `POSTGRES_PORT`, or `NATS_PORT` in `.env` before starting. The dashboard container proxies `/api` to the API on the compose network, so a changed host port does not require rebuilding the frontend.

### API keys and tenants

The quick-start stack runs with `ATLAS_AUTH_MODE=api_key` and mounts the example key file. To create your own key and policy:

```bash
# Print a token once and a hashed key record.
go run ./cmd/atlasstream keygen local default > /tmp/atlas-key.json

# Wrap the "key" object in the expected top-level object. Do not commit it.
mkdir -p deploy/auth
jq '{keys:[.key]}' /tmp/atlas-key.json > deploy/auth/keys.json

# Point the host mount at the generated file, then recreate the API.
# ATLAS_AUTH_KEYS_FILE_HOST=./deploy/auth/keys.json
docker compose --profile dashboard up -d
```

If `jq` is unavailable, copy the `key` object from `/tmp/atlas-key.json` into `{"keys":[...]}` by hand. Adjust `rate_limit`, `rate_burst`, and `daily_event_quota` in that file before starting if the defaults do not fit. The token is the value printed as `token`; paste it into the dashboard’s **Connect to AtlasStream** dialog. The public example token is for smoke tests only; replace it before exposing the stack. The `.gitignore` excludes `deploy/auth/*.json` except the example. To disable authentication for local debugging only, set `ATLAS_AUTH_MODE=none`; a production API role refuses that unless `ATLAS_ALLOW_INSECURE_API=true` is explicit.

Authentication applies to every `/api/v1` route. `GET /health`, `/ready`, and `/metrics` remain unauthenticated for probes. API keys are read at startup; rotate by updating the file and rolling the API replicas. At startup the API also verifies that every tenant named in the key file has a tenant row, so adding a key for a new tenant does not require a manual database insert.

### Security model and tenancy

- **Hashed credentials.** The keys file stores SHA-256 digests, never plaintext tokens. Authentication hashes the presented token and looks up that digest; the token is never stored or logged.
- **Tenant scope.** Every event, list, nearby query, area rollup, summary, and quota counter is scoped to the caller’s tenant. A known event ID from another tenant returns `404`. Event IDs remain globally unique, so reusing a known foreign UUID returns `409 id_conflict`; that reveals existence but never content.
- **Per-key policy.** `rate_limit`, `rate_burst`, and `daily_event_quota` are enforced per key. The daily quota is a soft admission counter: concurrent requests can overshoot slightly, and idempotent retries of an existing ID do not consume quota.
- **Application-level isolation.** Tenant filters live in store queries and are covered by integration tests. PostgreSQL row-level security is not enabled; direct database access is outside the API’s isolation boundary.
- **Least-privilege workers.** Worker processes do not load the API key file and expose only health and metrics. Only API roles mount tenant credentials.
- **Transport.** TLS is optional at the Go server because terminating at a trusted ingress is supported. Do not run API-key authentication over plaintext outside local development.

### Local development

Run dependencies in Docker but the API and Vite dev server on the host:

```bash
cp .env.example .env
docker compose up -d postgres nats

# terminal 1 - API
go run ./cmd/atlasstream

# terminal 2 - demo data
go run ./cmd/seed

# terminal 3 - dashboard
cd web
npm ci
npm run dev
```

Open **http://localhost:5173**. Vite proxies nothing by default when `VITE_API_BASE` is unset, so the dev dashboard calls `http://localhost:8080`. If you move the API, set `VITE_API_BASE=http://localhost:<port>` in `web/.env.local`.

### Run an active-active stack

The base Compose file runs one API and one worker. The HA override runs two of each behind Caddy, with no published API ports and a single edge entry point:

```bash
API_PORT=8090 WEB_PORT=3005 \
docker compose -f compose.yaml -f compose.ha.yaml \
  --profile dashboard up -d --build --scale api=2 --scale worker=2
```

Open **http://localhost:8090**. Caddy routes `/api`, `/health`, `/ready`, and `/metrics` across the API replicas and serves the dashboard for everything else. API and worker replicas share PostgreSQL, JetStream, and the durable consumer. Replicas are stateless for requests; advisory locks ensure only one outbox reconciler and one retention pass run at a time.

The override’s Caddy listener is plain HTTP for a local demonstration. Terminate TLS in front of it, use the Kubernetes ingress with cert-manager, or provide a Caddy TLS configuration for a real deployment.

A measured failover exercise is documented in [docs/load-testing.md](docs/load-testing.md): one API replica was killed and 20/20 readiness probes still returned `200`; one worker was killed during a 100 rps run, all 2,000 requests were accepted, and all 2,000 events were processed. Those are observations from one host, not a guarantee for every failure mode.

For Kubernetes, build and push images and apply `deploy/k8s`:

```bash
kubectl apply -k deploy/k8s
kubectl -n atlasstream get pods,hpa,pdb
```

The manifests include two API replicas, two workers, an HPA, PodDisruptionBudgets, probes, a hardened non-root security context, an ingress, and a backup CronJob. Read [deploy/k8s/README.md](deploy/k8s/README.md) before applying; secrets are intentionally not committed.

### Seeding options

```bash
go run ./cmd/seed                 # 72 deterministic Seattle events
go run ./cmd/seed -events 200     # a larger demo set
```

Seed events use deterministic UUIDs and are marked with `source = "seed"`. They are not presented as live data in the dashboard.

### Load your own geography

The Seattle fixtures are demo data only. Any WGS84 neighborhood polygons and
point assets can be loaded into the same database, and event enrichment follows
the imported catalog:

```bash
go run ./cmd/atlasstream geo-import \
  --neighborhoods ./path/to/neighborhoods.geojson \
  --assets ./path/to/assets.geojson
```

The import validates both FeatureCollections, applies pending migrations, and
upserts every feature in one transaction. Existing feature IDs are updated; rows
not present in the file are left alone. See [docs/geography.md](docs/geography.md)
for the GeoJSON contract, supported asset types, dry-run mode, and the fact that
the catalog is deployment-wide rather than tenant-scoped.

### Observability profile

```bash
docker compose --profile dashboard --profile observability up -d --build
```

- Grafana: http://localhost:3001 (defaults: `admin` / `atlas`; change `GRAFANA_PASSWORD`)
- Prometheus: http://localhost:9090
- API metrics: http://localhost:8080/metrics

The Grafana datasource and **AtlasStream Overview** dashboard are provisioned automatically. Prometheus loads the alert rules in `deploy/prometheus/alerts.yml`.

## Production operations

### TLS and edge security

The Go server can terminate TLS directly:

```bash
ATLAS_TLS_CERT_FILE=/etc/atlasstream/tls.crt \
ATLAS_TLS_KEY_FILE=/etc/atlasstream/tls.key \
go run ./cmd/atlasstream
```

Cert and key must be supplied together. The server enforces TLS 1.2+ and emits HSTS when TLS is active or `X-Forwarded-Proto: https` is set by a trusted proxy. The more common deployment is TLS termination at an ingress or load balancer; health probes remain plain HTTP inside the cluster. The Kubernetes ingress manifest includes cert-manager annotations as a starting point, not a working certificate authority.

### Retention

Workers delete terminal data older than the configured thresholds:

| Variable | Default | Scope |
| --- | ---: | --- |
| `ATLAS_RETENTION_ENABLED` | `true` | Enables the worker-side cleanup loop. |
| `ATLAS_RETENTION_INTERVAL` | `1h` | Time between passes. |
| `ATLAS_RETENTION_EVENT_MAX_AGE` | `720h` (30 days) | Processed/dead-lettered events. |
| `ATLAS_RETENTION_DLQ_MAX_AGE` | `2160h` (90 days) | Terminal dead-letter records. |
| `ATLAS_RETENTION_BATCH_SIZE` | `5000` | Rows deleted per statement. |

Retention is batched and guarded by an advisory lock so replicas do not run it concurrently. It deletes only terminal rows; `accepted`, `processing`, and `failed` events are never removed. The dead-letter age must be greater than or equal to the event age.

### Backups and restore

For a local PostgreSQL with `pg_dump`/`pg_restore` installed:

```bash
make backup
# writes backups/atlasstream-<UTC timestamp>.dump
make restore BACKUP=backups/atlasstream-20261205T231500Z.dump \
  ATLAS_RESTORE_CONFIRM=restore
```

The restore wrapper refuses to run without `ATLAS_RESTORE_CONFIRM=restore` because it replaces the target database objects. On Windows, use `scripts/backup.ps1` and `scripts/restore.ps1 -Force`. The Compose `ops` profile runs a daily `pg_dump` into the `backups` volume; the Kubernetes CronJob writes to a PersistentVolumeClaim. Neither path provides point-in-time recovery or WAL archiving. Configure PostgreSQL backups retained outside the host for a real deployment.

A pg_dump/pg_restore round trip was exercised against a scratch database in this repository: all three migrations were present, all 12 Seattle neighborhoods were restored, and PostGIS 3.4 was available afterward. The backup files are not committed.

### Migrations and rollback

Migrations are embedded in the binary and applied at startup under a PostgreSQL advisory lock. Forward migrations are transactional. Each migration has an explicit `*.down.sql`; roll back a known number of steps, or everything, with:

```bash
./bin/atlasstream migrate-down 1 --yes
./bin/atlasstream migrate-down all --yes
```

Down migrations are destructive. Take a backup first, and do not run an automatic rollback in production without a compatibility review. Rolling back `0003_key_quota` drops key attribution and its index; `0002_tenancy` drops tenant columns and their indexes; `0001_init` drops the event, enrichment, asset, and neighborhood tables.

### Live weather alerts

The optional National Weather Service connector is off by default. It runs in a worker-capable process (`ATLAS_ROLE=worker` or `all`), polls active alerts, normalizes them into AtlasStream events, and writes them under a tenant. The command below uses the default `all` role:

```bash
ATLAS_NWS_ENABLED=true \
ATLAS_NWS_AREA=WA \
ATLAS_NWS_TENANT=default \
ATLAS_NWS_INTERVAL=2m \
go run ./cmd/atlasstream
```

It uses the public `api.weather.gov` endpoint with a descriptive user agent. Alert IDs are deterministic across polls. Alerts without polygon or point geometry are skipped because AtlasStream needs a coordinate for spatial enrichment; current NWS feeds can therefore yield zero events in some regions. This is a real connector, not a promise that every alert is mappable. Respect the NWS API’s rate and usage guidance before enabling it at scale.

## Configuration

Environment variables are read from the process environment, with optional local loading from `.env` (or the path in `ATLAS_ENV_FILE`). See [`.env.example`](.env.example) for the full set.

| Variable | Default | Purpose |
| --- | --- | --- |
| `ATLAS_ENV` | `development` | One of `development`, `test`, `staging`, `production`. Production refuses `ATLAS_AUTH_MODE=none` for API roles unless explicitly overridden. |
| `ATLAS_ROLE` | `all` | `all`, `api`, or `worker`. Split roles for independent scaling. |
| `ATLAS_LOG_LEVEL` | environment-dependent | `debug`, `info`, `warn`, or `error`; empty uses the environment default. |
| `ATLAS_LOG_FORMAT` | environment-dependent | `auto`, `text`, or `json`; empty uses text in development and JSON elsewhere. |
| `ATLAS_HTTP_ADDR` | `:8080` | HTTP listen address. |
| `ATLAS_DATABASE_URL` | `postgres://atlas:atlas@localhost:5432/atlasstream?sslmode=disable` | PostgreSQL/PostGIS connection string. |
| `ATLAS_DB_MAX_CONNS` | `20` | Maximum pgx pool connections. |
| `ATLAS_NATS_URL` | `nats://localhost:4222` | JetStream endpoint. |
| `ATLAS_WORKERS` | `8` | Fixed worker goroutines. |
| `ATLAS_QUEUE_DEPTH` | `256` | Bounded in-process delivery queue. |
| `ATLAS_PROCESS_TIMEOUT` | `15s` | Per-delivery deadline. |
| `ATLAS_MAX_ATTEMPTS` | `5` | Attempts before dead-lettering. |
| `ATLAS_RETRY_BASE_DELAY` / `ATLAS_RETRY_MAX_DELAY` | `500ms` / `30s` | Exponential backoff bounds. |
| `ATLAS_ACK_WAIT` | `30s` | JetStream acknowledgement window. |
| `ATLAS_RECONCILE_INTERVAL` | `30s` | Outbox reconciler interval. |
| `ATLAS_STALE_PUBLISH_AFTER` | `10s` | Age before an unpublished event is republished. |
| `ATLAS_AUTH_MODE` | `none` in the binary; `api_key` in Compose/`.env.example` | `none` (local development) or `api_key`. API-key mode requires a keys file. Production API roles refuse `none` unless explicitly overridden. |
| `ATLAS_AUTH_KEYS_FILE` | empty | JSON file of hashed API keys and tenant policies. Read at startup. |
| `ATLAS_AUTH_KEYS_FILE_HOST` | `./deploy/auth/keys.example.json` | Compose-only host path mounted into API containers. |
| `ATLAS_ALLOW_INSECURE_API` | `false` | Explicitly permits `none` auth for an API role in production. Intended only for a trusted network. |
| `ATLAS_MAX_BODY_BYTES` | `1048576` | Maximum JSON request body. |
| `ATLAS_RATE_LIMIT_PER_SECOND` / `ATLAS_RATE_LIMIT_BURST` | `200` / `400` | Per-IP token bucket used when auth is disabled; `0` disables that dimension. With API keys, the per-key policy applies. |
| `ATLAS_CORS_ALLOWED_ORIGINS` | local origins | Comma-separated browser origins; `*` is allowed but not recommended with credentials. |
| `ATLAS_TLS_CERT_FILE` / `ATLAS_TLS_KEY_FILE` | empty | Optional direct TLS; supply both or neither. |
| `ATLAS_RETENTION_ENABLED` | `true` | Worker-side terminal-data cleanup. |
| `ATLAS_RETENTION_EVENT_MAX_AGE` / `ATLAS_RETENTION_DLQ_MAX_AGE` | `720h` / `2160h` | Event and dead-letter ages. |
| `ATLAS_NWS_ENABLED` | `false` | Poll active National Weather Service alerts from workers. |
| `ATLAS_NWS_AREA` / `ATLAS_NWS_TENANT` | `WA` / `default` | NWS area filter and destination tenant. |
| `ATLAS_ADMIN_TOKEN` | empty | Bearer token for the replay endpoint; empty disables replay. |
| `ATLAS_FAILURE_LAB_ENABLED` | `false` | Enables the fault-injection control plane. Never enable in production. |
| `ATLAS_FAILURE_LAB_TOKEN` | empty | Bearer token for failure-lab controls. |
| `ATLAS_METRICS_ENABLED` | `true` | Serves `/metrics`. |
| `ATLAS_TRACING_ENABLED` | `false` | Enables OTLP/HTTP tracing. |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | empty | Collector endpoint when tracing is enabled. |
| `VITE_API_BASE` | empty | Dashboard build-time API base; empty means same-origin `/api`. |
| `VITE_BASEMAP_MODE` | `offline` | `offline` (local dark base with neighborhood outlines, no outbound requests) or `remote` (online raster basemap). |
| `VITE_BASEMAP_STYLE` | empty | Optional MapLibre style URL; empty uses the selected built-in mode. |

Invalid configuration fails startup with a specific error rather than silently falling back.

## API

The complete contract, validation rules, and response shapes are in [docs/API.md](docs/API.md). All successful responses use an envelope:

```json
{"data": {"...": "..."}, "meta": {"...": "..."}}
```

Errors use `{"error": {"code": "...", "message": "...", "details": [...]}, "request_id": "..."}`.

### Create an event

When `ATLAS_AUTH_MODE=api_key`, add `Authorization: Bearer $ATLAS_API_KEY` (or `X-API-Key: $ATLAS_API_KEY`) to every `/api/v1` example below; `/health` and `/ready` do not require it.

```bash
curl -sS -X POST http://localhost:8080/api/v1/events \
  -H "Authorization: Bearer $ATLAS_API_KEY" \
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

A new event returns `202` with `"status": "accepted"`. Resubmitting the same event ID with identical content returns `200` and `"duplicate": true`.

### Query events

```bash
# Severity-4 road closures and power outages, newest first
curl -sS 'http://localhost:8080/api/v1/events?types=road_closure,power_outage&min_severity=4&limit=20'

# Events whose impact area intersects a downtown bounding box
curl -sS 'http://localhost:8080/api/v1/events?bbox=-122.36,47.59,-122.31,47.62&limit=20'

# Everything near a point
curl -sS 'http://localhost:8080/api/v1/events/nearby?lat=47.6062&lon=-122.3321&radius_m=1500'

# Neighborhood disruption pressure and database-backed summary
curl -sS 'http://localhost:8080/api/v1/areas/affected?window=24h&limit=10'
curl -sS 'http://localhost:8080/api/v1/metrics/summary?window=6h'
```

Key routes:

| Method | Path | Description |
| --- | --- | --- |
| `POST` | `/api/v1/events` | Ingest an event. |
| `GET` | `/api/v1/events` | Filtered, keyset-paginated event list. |
| `GET` | `/api/v1/events/{id}` | Event plus neighborhood/asset enrichment. |
| `GET` | `/api/v1/events/nearby` | Processed events within a radius. |
| `GET` | `/api/v1/areas/affected` | Neighborhood pressure ranking. |
| `GET` | `/api/v1/neighborhoods` | Reference polygons used for enrichment. |
| `GET` | `/api/v1/metrics/summary` | Status, type, latency, throughput, and area rollups. |
| `GET` | `/api/v1/system/overview` | Operational snapshot for the console. |
| `GET` | `/health`, `/ready`, `/metrics` | Liveness, dependency readiness, Prometheus exposition. |
| `POST` | `/api/v1/admin/replay` | Token-guarded replay of stored events. |

With API keys, each key has its own request rate and optional daily event quota; a limited or over-quota request returns `429` with `Retry-After`. With authentication disabled, the default is 200 requests/second per client IP with a burst of 400. Health, readiness, and metrics are exempt. See [docs/API.md](docs/API.md) for the key-file format, error codes, and tenant semantics.

## Dashboard

![Selected road closure with enrichment and event metadata](docs/assets/dashboard-event-detail.png)

*Event detail: severity, status, impact radius, timing, affected neighborhoods and assets, and the map footprint.*

The dashboard is deliberately a client of the public API. It provides:

- A MapLibre map with event impact circles, neighborhood pressure overlays, and selection.
- Filtering by event type, severity, status, and time window.
- An auto-refreshing event feed with detail inspection and seed-data labeling.
- Pipeline and system health cards: status counts, processing p95, backlog, workers, and dead letters.
- An API-key dialog that opens on `401`, keeps the token in `sessionStorage`, and never embeds it in the built assets.
- Responsive layout for narrow screens, keyboard-operable controls, and explicit loading/empty/error states.
- Configurable API base, basemap mode, and basemap style at build time.

The default basemap is a dark Esri raster style loaded over HTTPS. For offline or restricted deployments, set `VITE_BASEMAP_MODE=offline` to draw the neighborhood polygons served by the API on a local background; event layers and popups remain available. Offline mode makes no tile or glyph requests. Alternatively, set `VITE_BASEMAP_STYLE` to a self-hosted MapLibre style.

## Testing

```bash
make fmt-check        # gofmt check
make vet              # go vet ./...
make test             # unit tests (service-backed tests skip without endpoints)
make test-race        # race detector
make test-integration # PostGIS, JetStream, and API integration tests
make test-integration-race # the same suite with the race detector
make frontend-install # npm ci from the lockfile
make frontend-build   # tsc --noEmit && vite build
make compose-check    # validate base + HA Compose configuration
make k8s-check        # render the kustomization
```

`make test-integration` uses `ATLAS_TEST_DATABASE_URL` and `ATLAS_TEST_NATS_URL`, defaulting to the local compose services. The integration suites create and clean dedicated fixtures, and the migration test creates and drops a temporary database (the configured role needs `CREATEDB`). Use a disposable database, not one with data you care about.

Coverage includes:

- Request validation, JSON body limits, pagination cursors, filter parsing, and API error envelopes.
- API create/detail/list/nearby/area/summary flows against PostGIS, including duplicate and conflict responses.
- API-key authentication, `WWW-Authenticate`, tenant isolation for reads/lists/summaries, cross-tenant UUID conflicts, per-key daily quotas, and idempotent duplicate bypass.
- Ingestion idempotency, conflict detection, publish-failure reconciliation, and rate limiting.
- Worker-pool concurrency, context cancellation, processing timeouts, retries, duplicate acknowledgements, and worker restart accounting.
- Worker-only routing: health and metrics remain reachable while public API routes return `404`; workers do not require tenant credentials.
- PostGIS enrichment, keyset ordering, nearby searches, area pressure, and summary calculations against a real PostGIS database.
- JetStream stream creation (including concurrent replicas racing to create the same stream), durable consumption, ack-after-persist, redelivery, and dead-letter publication against a real NATS server.
- Migration forward/rollback, retention batching, advisory-lock leadership, and tenant schema isolation.
- Failure-lab activation, expiry, authorization, metrics, and validation.
- The frontend type-check and production build.

The same quality gates run in [.github/workflows/ci.yml](.github/workflows/ci.yml): `gofmt`, `go vet`, race-tested unit and integration suites, the dashboard build, base and HA Compose validation, container builds, and a rendered Kubernetes manifest check. Tagged releases build multi-architecture images and publish them to GHCR with SBOM and provenance attestations via [.github/workflows/release.yml](.github/workflows/release.yml).

```bash
docker pull ghcr.io/fetachino/atlasstream:v0.2.0       # API and worker binary
docker pull ghcr.io/fetachino/atlasstream-web:v0.2.0   # dashboard, static files behind nginx
```

Both images are published for `linux/amd64` and `linux/arm64`, tagged with the full version (`v0.2.0`), the semver form (`0.2.0`), and `latest`. The manifests under [deploy/k8s](deploy/k8s) reference the `v`-prefixed tags.

## Benchmarks and load tests

CPU-level benchmarks are reproducible with:

```bash
make bench
```

Median results from five runs on the recorded Windows host (see [docs/benchmarks.md](docs/benchmarks.md) for raw runs and methodology):

| Benchmark | Median | Allocations |
| --- | ---: | ---: |
| `ProcessDelivery` | 4,993 ns/op | 1,339 B/op, 15 allocs/op |
| `IngestPersistPublish` | 3,751 ns/op | 1,670 B/op, 12 allocs/op |
| `ValidateCreateEventInput` | 614.4 ns/op | 144 B/op, 2 allocs/op |
| `ParseEventType` | 32.21 ns/op | 0 allocs/op |

A measured active-active run at a target 400 requests/second sustained **386.36 requests/second** through Caddy with API-key authentication, **24,000/24,000** accepted requests, p50 **11.24 ms**, p95 **24.22 ms**, and p99 **44.66 ms**. All 24,000 events were processed; database-observed ingestion-to-processed latency was p50 **112 ms**, p95 **166 ms**, and p99 **342 ms**. A 30-second probe at a target 1,000 requests/second accepted **30,000/30,000** requests at **939.69 requests/second**, with p95 **50.31 ms**; all 30,000 were processed. The stack used two API replicas and two workers on one Windows/Docker Desktop host, with a benchmark key whose limit was raised to 1,000 rps. Full method, raw output, failover results, and limitations: [docs/load-testing.md](docs/load-testing.md).

These numbers are not a production capacity claim. They are single-host observations with loopback networking, a local database and broker, and no WAN latency. The repository does not claim linear scaling, multi-region behavior, or behavior beyond the documented failure exercises.

## Failure laboratory

The failure lab is disabled by default and must never be enabled in production. It exists to demonstrate and test bounded behavior under stress.

```bash
ATLAS_FAILURE_LAB_ENABLED=true \
ATLAS_FAILURE_LAB_TOKEN=local-only-token \
go run ./cmd/atlasstream
```

Then inspect or activate a fault:

```bash
curl -sS http://localhost:8080/api/v1/admin/failure-lab \
  -H 'Authorization: Bearer local-only-token'

curl -sS -X POST http://localhost:8080/api/v1/admin/failure-lab/activate \
  -H 'Authorization: Bearer local-only-token' \
  -H 'Content-Type: application/json' \
  -d '{"mode":"db_unavailable","duration_seconds":15}'

curl -sS -X POST http://localhost:8080/api/v1/admin/failure-lab/stop \
  -H 'Authorization: Bearer local-only-token'
```

Supported modes: `db_unavailable`, `db_slow`, `worker_termination`, `queue_saturation`, `consumer_interruption`, `duplicate_delivery`, and `traffic_spike`. Timed faults self-expire; a restart also clears every fault. Faults are process-local, and the split Compose roles put the engine in the worker process; use a manual `ATLAS_ROLE=all` process for modes that manipulate workers or the consumer.

Walkthroughs, expected signals, and safety notes: [docs/failure-lab.md](docs/failure-lab.md).

## Observability and operations

- **Logs:** structured text in interactive development and JSON by default elsewhere, with request ID, event ID, worker name, attempt, and error class where relevant. `ATLAS_LOG_LEVEL` and `ATLAS_LOG_FORMAT` override both.
- **Metrics:** `atlas_api_*`, `atlas_events_*`, `atlas_event_processing_duration_seconds`, `atlas_event_end_to_end_seconds`, `atlas_jetstream_pending`, `atlas_queue_depth`, `atlas_worker_*`, and database operation histograms. Labels are bounded by route, operation, event type, status, and error class.
- **Readiness:** `/ready` checks PostgreSQL and the attached consumer. Use it for load-balancer gating; `/health` is liveness only.
- **Alerts:** API down, 5xx ratio, API p95, consumer backlog, dead letters, repeated worker restarts, and end-to-end p95 are defined in `deploy/prometheus/alerts.yml`.
- **Tracing:** supply an OTLP/HTTP collector endpoint and set `ATLAS_TRACING_ENABLED=true`. A collector is not bundled.
- **Runbook:** [docs/runbook.md](docs/runbook.md) covers alert triage, dead-letter replay, recovery, and security notes.

## Project layout

```text
cmd/
  atlasstream/      API and pipeline entrypoint
  seed/             deterministic Seattle demo data
  loadgen/          HTTP load generator
internal/
  api/              Chi router, middleware, handlers, admin endpoints
  auth/             hashed API keys, tenants, per-key limits and quotas
  broker/           JetStream streams, durable consumer, publisher
  config/           environment parsing and validation
  connectors/       National Weather Service alert ingestion
  domain/           event model, validation, errors, spatial types
  engine/           bounded worker pool, retries, outbox reconciler
  failurelab/       opt-in fault injection
  geography/        strict GeoJSON reference-catalog parser
  ingest/           idempotent ingest service
  observability/    Prometheus registry, OTLP tracing, logging
  seed/             reference geography and event fixtures
  store/            pgx/PostGIS queries, migrations, advisory locks, retention
  version/          build metadata
web/                Vite + TypeScript + MapLibre dashboard
deploy/             Compose edge, Caddy, auth examples, Prometheus, Grafana, K8s
docs/               API, geography, benchmarks, failure lab, load testing, runbook
scripts/            check, load-test, backup, and restore wrappers
```

## Limitations

AtlasStream is production-minded, not certified for every production environment. Known boundaries:

- **At-least-once, not exactly-once.** Broker deduplication has a finite window, and delivery spans JetStream and PostgreSQL. The database terminal-state guard makes effects idempotent, but AtlasStream does not claim exactly-once delivery.
- **Application-level tenancy.** Every store query is tenant-scoped and covered by integration tests, but PostgreSQL row-level security is not enabled. Direct database credentials bypass tenant isolation.
- **Static API keys.** Keys are hashed at rest and loaded at startup; there is no OIDC/SSO, key-management API, or zero-downtime live reload. Rotation requires a rolling restart.
- **Soft quotas and per-replica limits.** Daily quotas are admission counters that can overshoot under concurrency. Token buckets are process-local, so a multi-replica deployment’s aggregate limit is per replica unless an edge limit is added.
- **Single-region evidence.** Active-active API/worker replicas and process-kill failover were exercised on one host. Multi-node contention, network partitions, broker failover, and multi-region behavior are not measured.
- **Failure injection is process-local.** It does not simulate disk loss, broker corruption, or a network partition.
- **Backup is not point-in-time recovery.** The scripts and CronJob use logical `pg_dump`; they do not archive WAL. Restore is manual and destructive by design. Retention covers terminal events and dead letters, not every operational table.
- **Reference geography scope.** Enrichment uses point events with a fixed impact radius and a deployment-wide neighborhood/asset catalog. The bundled fixtures cover Seattle, but `geo-import` loads any WGS84 catalog. Geography is not tenant-scoped, line/polygon events are not modeled, and the NWS connector skips alerts without geometry.
- **One real connector.** National Weather Service alerts are the only external feed. There are no 511, utility, CAD, or webhook connectors yet.
- **Benchmarks are bounded.** They cover CPU hot paths, a 400 rps sustained run, a 600 rps probe, and process-kill failover on one Windows/Docker Desktop host. They do not establish a universal capacity limit, long-run soak behavior, or browser rendering budgets.
- **Basemap choice.** The default build is offline: a local dark base with neighborhood outlines and no outbound basemap requests. Setting `VITE_BASEMAP_MODE=remote` uses Esri’s online style, which sends map requests to Esri and requires outbound HTTPS. The Compose HA edge is plain HTTP; TLS belongs at an ingress or equivalent edge.

## Roadmap

- OIDC/SSO, key rotation without restart, and PostgreSQL row-level security for defense in depth.
- More inbound connectors and signed webhook subscriptions for real infrastructure feeds.
- More expressive impact modeling: line and polygon events, time-varying closures, and asset criticality.
- Point-in-time recovery, restore drills, and an expand/contract migration playbook for zero-downtime schema changes.
- Multi-node and multi-region fault tests, distributed load generation, and longer soak runs.
- Browser performance budgets and richer accessibility testing for the dashboard.
- A bundled OpenTelemetry collector with trace exemplars in the observability profile.
- Saved views and alert-to-event correlation in the console.

## Contributing

Issues and focused pull requests are welcome. Before opening a PR:

```bash
make fmt-check
make vet
make test
make frontend-install
make frontend-build
```

Add a regression test for behavior changes. Keep public API and metric changes documented in `docs/API.md` and the relevant runbook section. Do not commit secrets, local `.env` files, or generated load-test artifacts. Report vulnerabilities privately per [SECURITY.md](SECURITY.md), not in a public issue. Release notes live in [CHANGELOG.md](CHANGELOG.md).

## License

Apache License 2.0. See [LICENSE](LICENSE).
