# AtlasStream

**Real-time geospatial event processing for city infrastructure operations.**

AtlasStream ingests road closures, transit delays, power outages, severe weather, accessibility obstructions, maintenance work, and emergency disruptions; processes them through a durable, concurrent Go pipeline; enriches them against PostGIS reference data; and serves the result through a versioned REST API and a MapLibre operations console.

[![CI](https://github.com/fetachino/atlasstream/actions/workflows/ci.yml/badge.svg)](https://github.com/fetachino/atlasstream/actions/workflows/ci.yml)
[![Go 1.26+](https://img.shields.io/badge/Go-1.26%2B-00ADD8?logo=go&logoColor=white)](https://go.dev/)
[![License: Apache-2.0](https://img.shields.io/badge/License-Apache--2.0-blue.svg)](LICENSE)

![AtlasStream operations console showing the Seattle map, event feed, filters, and pipeline metrics](docs/assets/dashboard-overview.png)

*The operations console: live event markers, spatial area pressure, filters, and pipeline visibility. The map uses Seattle seed data in this screenshot.*

## What it does

- **Durable ingestion.** Events are written to PostgreSQL before they are published to NATS JetStream. If the publish fails, a reconciler republishes unpublished rows.
- **At-least-once processing.** A durable pull consumer acknowledges each message only after the enrichment transaction commits. Duplicate deliveries are safe.
- **Bounded concurrency.** A fixed worker pool consumes from a bounded in-process queue; a full queue stops fetching instead of growing memory without limit. Per-delivery timeouts, exponential retries, and a dead-letter path are built in.
- **Spatial enrichment.** PostGIS finds neighborhoods and point assets inside each event's impact radius, with GiST indexes and a generated Web Mercator geometry for map queries.
- **A real query API.** Filter by type, status, severity, time, source, neighborhood, or bounding box; paginate with keyset cursors; query nearby events, area pressure, and database-backed operational summaries.
- **An operations dashboard.** A responsive dark interface built with TypeScript, Vite, and MapLibre GL, consuming the public API rather than a private data path.
- **Production-shaped observability.** Prometheus metrics with bounded labels, JSON structured logs, request IDs, and optional OpenTelemetry OTLP/HTTP tracing. Grafana dashboard and alert rules are included.
- **Failure laboratory.** Opt-in, token-guarded fault injection for database outages, slow storage, worker termination, queue saturation, consumer pauses, duplicate delivery, and traffic spikes. Disabled by default.
- **Evidence, not vibes.** Unit tests, PostGIS and JetStream integration tests, a reproducible load generator, CPU-level benchmarks, CI, and an honest account of what has not been measured.

## Architecture

```mermaid
flowchart LR
  producers["Event producers<br/>and load generator"] -->|POST /api/v1/events| api["AtlasStream API"]
  api -->|"validate, insert, mark unpublished"| pg[("PostgreSQL 16<br/>+ PostGIS 3.4")]
  api -->|publish events.raw.*| nats[("NATS JetStream<br/>ATLAS_EVENTS")]
  api -. unpublished rows .-> reconciler["Outbox reconciler"]
  reconciler -->|republish| nats
  nats -->|durable pull| workers["Bounded worker pool"]
  workers -->|"claim + enrich + complete"| pg
  workers -->|ack after commit| nats
  workers -->|"attempts exhausted"| dlq[("ATLAS_DEAD_LETTERS")]
  web["MapLibre dashboard"] -->|REST queries| api
  api -->|read models| pg
  api -->|/metrics| prom["Prometheus + Grafana"]
  workers -. OTLP traces .-> otel["OpenTelemetry collector"]
```

**Ingest path.** The API validates a request, inserts the event with `published_at = NULL`, then publishes the canonical event to `events.raw.<type>`. The stream uses a message ID for broker-side deduplication. If the publish fails after the insert, the event is still durable and the reconciler publishes it later.

**Process path.** The durable `atlas-processor` consumer pulls messages into a bounded queue. Workers claim an event in PostgreSQL, calculate its affected neighborhoods and assets, mark it processed, and only then acknowledge the message. A failed attempt records the error and returns a delayed negative acknowledgement with exponential backoff. After the configured attempts, the event is dead-lettered to PostgreSQL and `ATLAS_DEAD_LETTERS`.

**Query path.** The dashboard calls the same `/api/v1` endpoints available to any client. Spatial filters operate on indexed `geometry` columns; list endpoints use keyset pagination rather than offsets.

### Delivery semantics

AtlasStream is **at-least-once**, not exactly-once. The pieces that make that safe:

- JetStream message deduplication uses a stable event ID and a configurable duplicate window.
- `BeginProcessing` rejects re-processing of terminal events, so a redelivery cannot duplicate enrichment rows.
- A worker acknowledges only after the database transaction commits. A crash after the commit and before the ack causes a redelivery, which is acknowledged without changing the result.
- Admin replay intentionally reopens events; it is an operator action, not normal delivery.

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

Open **http://localhost:3000**. The API is at **http://localhost:8080**.

The seed command publishes 72 Seattle-area events. They may appear as `accepted` briefly while the reconciler and worker pool process them. To verify:

```bash
curl -sS http://localhost:8080/ready
curl -sS 'http://localhost:8080/api/v1/metrics/summary?window=24h' | head -c 500
```

To stop the stack:

```bash
docker compose --profile dashboard down
```

If the default ports are occupied, set `API_PORT`, `WEB_PORT`, `POSTGRES_PORT`, or `NATS_PORT` in `.env` before starting. The dashboard container proxies `/api` to the API on the compose network, so a changed host port does not require rebuilding the frontend.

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

### Seeding options

```bash
go run ./cmd/seed                 # 72 deterministic Seattle events
go run ./cmd/seed -events 200     # a larger demo set
```

Seed events use deterministic UUIDs and are marked with `source = "seed"`. They are not presented as live data in the dashboard.

### Observability profile

```bash
docker compose --profile dashboard --profile observability up -d --build
```

- Grafana: http://localhost:3001 (defaults: `admin` / `atlas`; change `GRAFANA_PASSWORD`)
- Prometheus: http://localhost:9090
- API metrics: http://localhost:8080/metrics

The Grafana datasource and **AtlasStream Overview** dashboard are provisioned automatically. Prometheus loads the alert rules in `deploy/prometheus/alerts.yml`.

## Configuration

Environment variables are read from the process environment, with optional local loading from `.env` (or the path in `ATLAS_ENV_FILE`). See [`.env.example`](.env.example) for the full set.

| Variable | Default | Purpose |
| --- | --- | --- |
| `ATLAS_ENV` | `development` | One of `development`, `test`, `staging`, `production`. |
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
| `ATLAS_RATE_LIMIT_PER_SECOND` / `ATLAS_RATE_LIMIT_BURST` | `200` / `400` | Per-IP API token bucket; `0` disables that dimension. |
| `ATLAS_ADMIN_TOKEN` | empty | Bearer token for the replay endpoint; empty disables replay. |
| `ATLAS_FAILURE_LAB_ENABLED` | `false` | Enables the fault-injection control plane. Never enable in production. |
| `ATLAS_FAILURE_LAB_TOKEN` | empty | Bearer token for failure-lab controls. |
| `ATLAS_METRICS_ENABLED` | `true` | Serves `/metrics`. |
| `ATLAS_TRACING_ENABLED` | `false` | Enables OTLP/HTTP tracing. |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | empty | Collector endpoint when tracing is enabled. |
| `VITE_API_BASE` | empty | Dashboard build-time API base; empty means same-origin `/api`. |
| `VITE_BASEMAP_STYLE` | empty | Optional MapLibre style URL; empty uses the built-in dark style. |

Invalid configuration fails startup with a specific error rather than silently falling back.

## API

The complete contract, validation rules, and response shapes are in [docs/API.md](docs/API.md). All successful responses use an envelope:

```json
{"data": {"...": "..."}, "meta": {"...": "..."}}
```

Errors use `{"error": {"code": "...", "message": "...", "details": [...]}, "request_id": "..."}`.

### Create an event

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

The default limit is 200 requests/second per IP with a burst of 400. Health, readiness, and metrics are exempt. A limited request returns `429` and `Retry-After`.

## Dashboard

![Selected road closure with enrichment and event metadata](docs/assets/dashboard-event-detail.png)

*Event detail: severity, status, impact radius, timing, affected neighborhoods and assets, and the map footprint.*

The dashboard is deliberately a client of the public API. It provides:

- A MapLibre map with event impact circles, neighborhood pressure overlays, and selection.
- Filtering by event type, severity, status, and time window.
- A live event feed with detail inspection and seed-data labeling.
- Pipeline and system health cards: status counts, processing p95, backlog, workers, and dead letters.
- Responsive layout for narrow screens, keyboard-operable controls, and explicit loading/empty/error states.
- Configurable API base and basemap at build time.

The default basemap is a dark Esri style loaded over HTTPS. For offline or restricted deployments, set `VITE_BASEMAP_STYLE` to a self-hosted MapLibre style.

## Testing

```bash
make fmt-check        # gofmt check
make vet              # go vet ./...
make test             # unit tests (service-backed tests skip without endpoints)
make test-race        # race detector
make test-integration # PostGIS, JetStream, and API integration tests
make frontend-install # npm ci from the lockfile
make frontend-build   # tsc --noEmit && vite build
```

`make test-integration` uses `ATLAS_TEST_DATABASE_URL` and `ATLAS_TEST_NATS_URL`, defaulting to the local compose services. The integration suites create and clean dedicated fixtures; use a disposable database, not one with data you care about.

Coverage includes:

- Request validation, JSON body limits, pagination cursors, filter parsing, and API error envelopes.
- API create/detail/list/nearby/area/summary flows against PostGIS, including duplicate and conflict responses.
- Ingestion idempotency, conflict detection, publish-failure reconciliation, and rate limiting.
- Worker-pool concurrency, context cancellation, processing timeouts, retries, duplicate acknowledgements, and worker restart accounting.
- PostGIS enrichment, keyset ordering, nearby searches, area pressure, and summary calculations against a real PostGIS database.
- JetStream stream creation, durable consumption, ack-after-persist, redelivery, and dead-letter publication against a real NATS server.
- Failure-lab activation, expiry, authorization, metrics, and validation.
- The frontend type-check and production build.

The same quality gates run in [.github/workflows/ci.yml](.github/workflows/ci.yml), including a PostGIS service, a JetStream-enabled NATS service, the dashboard build, and a container build with `docker compose config --quiet`.

## Benchmarks and load tests

CPU-level benchmarks are reproducible with:

```bash
make bench
```

Median results from five runs on the recorded Windows host (see [docs/benchmarks.md](docs/benchmarks.md) for raw runs and methodology):

| Benchmark | Median | Allocations |
| --- | ---: | ---: |
| `ProcessDelivery` | 4,688 ns/op | 1,307 B/op, 15 allocs/op |
| `IngestPersistPublish` | 6,282 ns/op | 1,606 B/op, 12 allocs/op |
| `ValidateCreateEventInput` | 1,089 ns/op | 144 B/op, 2 allocs/op |
| `ParseEventType` | 58.5 ns/op | 0 allocs/op |

A measured local load test at a target 50 requests/second sustained **49.63 requests/second** with **1,000/1,000** accepted requests, p50 **10.14 ms**, p95 **44.51 ms**, and p99 **65.90 ms**. The run used loopback networking on a single host. Full method, raw output, and limitations: [docs/load-testing.md](docs/load-testing.md).

These numbers are not a production capacity claim. The repository does not claim measured throughput beyond the runs documented, and does not claim linear scaling, HA failover, or multi-region behavior.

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

Supported modes: `db_unavailable`, `db_slow`, `worker_termination`, `queue_saturation`, `consumer_interruption`, `duplicate_delivery`, and `traffic_spike`. Timed faults self-expire; a restart also clears every fault.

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
  broker/           JetStream streams, durable consumer, publisher
  config/           environment parsing and validation
  domain/           event model, validation, errors, spatial types
  engine/           bounded worker pool, retries, outbox reconciler
  failurelab/       opt-in fault injection
  ingest/           idempotent ingest service
  observability/    Prometheus registry, OTLP tracing, logging
  seed/             reference geography and event fixtures
  store/            pgx/PostGIS queries, migrations, tracing
  version/          build metadata
web/                Vite + TypeScript + MapLibre dashboard
deploy/             Prometheus rules and Grafana provisioning
docs/               API, benchmarks, failure lab, load testing, runbook
scripts/            local check and load-test wrappers
```

## Limitations

AtlasStream is a serious reference implementation, not a certified production system. Known boundaries:

- **Single API process.** Restarts are safe because state is durable, but there is no active-active API deployment, leader election, or measured horizontal-scaling story.
- **No authentication on the public ingest/query API.** Admin and failure-lab routes have bearer tokens; everything else relies on network placement. Put an authenticated gateway in front of it for nontrivial deployments.
- **No TLS in the Go server.** Terminate TLS at a reverse proxy.
- **At-least-once only.** Broker deduplication has a finite window. The database guards terminal events, but exactly-once delivery is not provided.
- **Demo geography, not live feeds.** The seed data covers Seattle. There are no connectors to 511, utility, weather, or CAD systems in this version.
- **Failure injection is process-local.** It does not simulate network partitions, broker corruption, disk loss, or multi-node failure.
- **No automated backups, retention jobs, or migration rollback.** NATS has configurable max age and max bytes; PostgreSQL retention and backup are deployment responsibilities.
- **Benchmarks are limited.** They cover CPU-level hot paths and one short 50 rps local run. They do not establish a maximum ingest rate, soak behavior, or browser rendering limits.
- **Remote basemap by default.** The bundled Esri style requires outbound HTTPS unless you provide another style.
- **Not multi-tenant.** There is no tenant isolation, per-tenant quotas, or schema-level separation.

## Roadmap

- Inbound connectors and normalization adapters for real infrastructure feeds.
- Ingest authentication and signed webhook subscriptions.
- More expressive impact modeling: line and polygon events, time-varying closures, and asset criticality.
- Migration tooling with forward/backward compatibility and automated backups.
- Multi-instance API and consumer scaling, with measured contention and failover tests.
- Longer soak tests, distributed load generation, and browser performance budgets.
- Trace collector and exemplar wiring in the observability profile.
- Saved views and richer accessibility testing for the dashboard.

## Contributing

Issues and focused pull requests are welcome. Before opening a PR:

```bash
make fmt-check
make vet
make test
make frontend-install
make frontend-build
```

Add a regression test for behavior changes. Keep public API and metric changes documented in `docs/API.md` and the relevant runbook section. Do not commit secrets, local `.env` files, or generated load-test artifacts.

## License

Apache License 2.0. See [LICENSE](LICENSE).
