# Failure laboratory

AtlasStream ships an opt-in fault-injection surface for proving that retries,
timeouts, backpressure, DLQ handling, and worker supervision behave as designed.
It is not a chaos-engineering control plane and it is not enabled in the demo or
production defaults.

## Safety model

- `ATLAS_FAILURE_LAB_ENABLED=false` by default. The control routes do not exist when off.
- When enabled, `ATLAS_FAILURE_LAB_TOKEN` is required and every control call needs a
  constant-time-compared bearer token.
- The configuration parser refuses to enable the lab when `ATLAS_ENV=production`.
- `db_unavailable` returns `503` at the API boundary but keeps `/health`, `/ready`,
  `/metrics`, and the lab control plane reachable so recovery is possible.
- Continuous faults expire automatically. Activations are capped at 5 minutes.
- Faults are process-local. Restarting the API clears all of them.

## Start a lab instance

```bash
docker compose up -d postgres nats
ATLAS_FAILURE_LAB_ENABLED=true \
ATLAS_FAILURE_LAB_TOKEN=local-only-token \
go run ./cmd/atlasstream
```

PowerShell:

```powershell
docker compose up -d postgres nats
$env:ATLAS_FAILURE_LAB_ENABLED = 'true'
$env:ATLAS_FAILURE_LAB_TOKEN = 'local-only-token'
go run ./cmd/atlasstream
```

The examples below assume `TOKEN=local-only-token` and a local API on port 8080.

## Control plane

| Method | Path | Purpose |
| --- | --- | --- |
| GET | `/api/v1/admin/failure-lab` | Current state and supported modes. |
| POST | `/api/v1/admin/failure-lab/activate` | Start a continuous fault or run a one-shot action. |
| POST | `/api/v1/admin/failure-lab/stop` | Clear a fault and release any paused gate. |

All calls require `Authorization: Bearer $TOKEN`.

```bash
curl -sS http://localhost:8080/api/v1/admin/failure-lab \
  -H 'Authorization: Bearer local-only-token'
```

Example active state:

```json
{
  "data": {
    "enabled": true,
    "mode": "db_unavailable",
    "active": true,
    "started_at": "2026-01-01T12:00:00Z",
    "ends_at": "2026-01-01T12:00:30Z",
    "remaining_seconds": 22.4,
    "details": {"duration_seconds": 30}
  },
  "meta": {"modes": ["db_unavailable", "db_slow", "worker_termination",
    "queue_saturation", "consumer_interruption", "duplicate_delivery",
    "traffic_spike"]}
}
```

## Modes

Continuous modes accept `duration_seconds` (default 15, minimum 1, maximum 300).

| Mode | What it injects | What to observe |
| --- | --- | --- |
| `db_unavailable` | Every store operation returns a database error; non-control API calls return 503. | `/ready` reports `database: fault-injected`; API 503s; after expiry, ingestion and processing recover without restart. |
| `db_slow` | 400 ms delay before every store operation and at the API boundary. | API and processing latency increase; if the processing timeout is configured below the induced delay, attempts fail and retry. No data is corrupted or silently dropped. |
| `worker_termination` | Terminates one worker goroutine immediately; supervision restarts it after the configured restart delay. | `atlas_worker_restarts_total` increases; `atlas_workers` returns to its configured value; throughput dips briefly. |
| `queue_saturation` | Pauses workers between dequeue and processing while fetches continue. | In-process `atlas_queue_depth` fills, then backpressure stops fetches; `atlas_jetstream_pending` grows. Releasing the fault drains the backlog. |
| `consumer_interruption` | Pauses JetStream fetches; messages remain pending in the durable consumer. | `atlas_consumer_fetches_disabled` is 1 and pending rises; after expiry, pending messages are delivered and acknowledged. |
| `duplicate_delivery` | Republishes an existing event with a fresh message ID, bypassing JetStream publish dedupe. | Event processing is idempotent: no duplicate enrichment, no duplicate side effects; one-shot state records the event ID. |
| `traffic_spike` | Submits up to 100 synthetic Seattle events through the normal ingest service. | Ingest rate rises; the bounded queue and backpressure absorb the burst; API remains responsive unless the load exceeds capacity. |

`worker_termination` performs its action once at activation; the state remains
active until the timer expires so the recovery window is observable.

## Walkthroughs

### Database outage and automatic recovery

```bash
curl -sS -X POST http://localhost:8080/api/v1/admin/failure-lab/activate \
  -H 'Authorization: Bearer local-only-token' \
  -H 'Content-Type: application/json' \
  -d '{"mode":"db_unavailable","duration_seconds":20}'

# While active:
curl -i http://localhost:8080/ready
curl -i http://localhost:8080/api/v1/events

# After 20 seconds, without restarting:
curl -sS http://localhost:8080/ready
curl -sS 'http://localhost:8080/api/v1/metrics/summary?window=1h'
```

The API gate responds with `503` and `Retry-After: 2`. Readiness reports a
`fault-injected` database, not a generic crash. The worker pipeline continues to
retry with bounded exponential backoff; when the fault clears, redelivery resumes.

```bash
curl -sS -X POST http://localhost:8080/api/v1/admin/failure-lab/stop \
  -H 'Authorization: Bearer local-only-token'
```

### Queue saturation and backpressure

```bash
curl -sS -X POST http://localhost:8080/api/v1/admin/failure-lab/activate \
  -H 'Authorization: Bearer local-only-token' \
  -H 'Content-Type: application/json' \
  -d '{"mode":"queue_saturation","duration_seconds":30}'

curl -sS http://localhost:8080/metrics | grep -E 'atlas_(queue_depth|workers_paused|jetstream_pending)'
```

The in-process queue is bounded by `ATLAS_QUEUE_DEPTH`. Once it fills, the fetch
loop stops accepting more messages rather than allocating without limit. The
durable consumer still holds the backlog. Releasing the gate drains it in order of
delivery, subject to normal retry timing.

### Duplicate delivery

Choose an event that has already been processed:

```bash
EVENT_ID=$(curl -sS 'http://localhost:8080/api/v1/events?status=processed&limit=1' \
  | python -c 'import json,sys; print(json.load(sys.stdin)["data"][0]["id"])')

curl -sS -X POST http://localhost:8080/api/v1/admin/failure-lab/activate \
  -H 'Authorization: Bearer local-only-token' \
  -H 'Content-Type: application/json' \
  -d "{\"mode\":\"duplicate_delivery\",\"event_id\":\"$EVENT_ID\"}"
```

The duplicate is published with a new `Nats-Msg-Id` to bypass JetStream's publish
dedupe. The engine sees a terminal event on `BeginProcessing`, acknowledges the
delivery, and does not re-run enrichment. Confirm `attempts` and `processed_at`
did not change:

```bash
curl -sS "http://localhost:8080/api/v1/events/$EVENT_ID"
```

### Traffic spike

```bash
curl -sS -X POST http://localhost:8080/api/v1/admin/failure-lab/activate \
  -H 'Authorization: Bearer local-only-token' \
  -H 'Content-Type: application/json' \
  -d '{"mode":"traffic_spike","count":50}'
```

The response reports `requested`, `created`, `duplicates`, `failed`, and the first
error. The synthetic events use `source=failure-lab` and carry a
`failure_lab: true` attribute, so they can be excluded from analysis.

### Worker termination

```bash
curl -sS -X POST http://localhost:8080/api/v1/admin/failure-lab/activate \
  -H 'Authorization: Bearer local-only-token' \
  -H 'Content-Type: application/json' \
  -d '{"mode":"worker_termination","duration_seconds":10}'

curl -sS http://localhost:8080/metrics | grep atlas_worker_restarts_total
```

The worker finishes any delivery already in its hands and exits at its next loop
boundary; the supervisor starts a replacement goroutine. Because a process can
still crash mid-delivery, the pipeline remains at-least-once rather than exactly-once.

## Metrics

| Metric | Meaning |
| --- | --- |
| `atlas_failure_lab_active` | 1 while a fault is active. |
| `atlas_failure_lab_activations_total{mode}` | Activation count by mode. |
| `atlas_consumer_fetches_disabled` | 1 while fetches are paused. |
| `atlas_workers_paused` | 1 while the worker gate is closed. |
| `atlas_worker_restarts_total` | Worker goroutines restarted after termination. |
| `atlas_queue_depth`, `atlas_jetstream_pending`, `atlas_jetstream_ack_pending` | Backlog boundaries. |

## Automated coverage

The fault controller has unit tests for disabled-by-default behavior, recovery,
timer expiry, queue gates, consumer gates, worker termination, one-shot details,
and mode parsing. API tests cover disabled behavior, bearer authentication, invalid
modes, database faults, and control-plane reachability. Engine tests prove
ack-after-persist, retry/Nak behavior, DLQ exhaustion, duplicate terminal handling,
timeouts, and worker restart. Run:

```bash
go test ./internal/failurelab ./internal/api ./internal/engine -count=1 -v
```

## Limitations

- Faults affect one process. With the split `api` and `worker` Compose roles, the
  API process has no engine, so `queue_saturation`, `consumer_interruption`, and
  `worker_termination` need a process running `ATLAS_ROLE=all` (the manual lab
  command above) or a deployment where the lab is attached to a worker. Do not
  assume an HA edge will route every request to the faulted API replica.
- `db_slow` is a fixed 400 ms delay, not a configurable latency distribution.
- The lab does not partition the network or corrupt the database. Those failure
  modes are outside its scope and should be tested with infrastructure tooling.
- The control plane has no audit log beyond structured activation/stop logs. Do not
  expose it to untrusted networks even with a token.
- The lab is separate from API-key authentication and is disabled in production by
  configuration. It is not a substitute for host-, broker-, or database-level chaos
  testing.
