# Operations runbook

This runbook covers the local/compose deployment and the failure modes the
repository is designed to demonstrate. It is a starting point for a real
on-call rotation, not a substitute for environment-specific procedures.

AtlasStream runs API and worker roles independently. The base Compose file has one
of each; `compose.ha.yaml` runs two of each behind Caddy. PostgreSQL/PostGIS and the
JetStream stream are the durable system of record. API and worker processes are
disposable, and replicas coordinate through advisory locks rather than a leader
election service.

## First five minutes

Set the endpoint for the deployment you are debugging. The base stack uses port
8080; the HA override commonly uses 8090.

```bash
API=${ATLAS_API_URL:-http://localhost:8080}
AUTH=()
if [ -n "${ATLAS_API_KEY:-}" ]; then AUTH=(-H "Authorization: Bearer $ATLAS_API_KEY"); fi

docker compose ps
curl -sS "$API/health"
curl -sS "$API/ready"
docker compose logs --tail=200 api worker
curl -sS "${AUTH[@]}" "$API/metrics" | grep -E 'atlas_(jetstream_pending|queue_depth|worker_busy|events_dead_lettered_total)'
```

Also open the dashboard and Grafana if the observability profile is running:

- Dashboard: `http://localhost:3000` (compose `web`), or `http://localhost:8090` for the HA edge
- Grafana: `http://localhost:3001` (observability profile; credentials from the environment)
- Prometheus: `http://localhost:9090` (observability profile)

If the dashboard shows the API-key dialog, the API requires a key. Paste a token
from the deployment’s key file; the browser keeps it in `sessionStorage`. A `401`
with `WWW-Authenticate: Bearer` means the key is missing or not recognized.

Record the request ID from any failing response. The API returns it in
`request_id` and logs it on the `http request` line.

## Alert quick reference

| Alert | Threshold | Start here |
| --- | --- | --- |
| `AtlasStreamDown` | scrape failing for 2m | [AtlasStreamDown](#atlasstreamdown) |
| `AtlasStreamHighAPIErrorRate` | 5xx ratio >5% for 5m | [High API error rate](#high-api-error-rate) |
| `AtlasStreamSlowAPIP95` | p95 >2s for 10m | [Slow API](#slow-api) |
| `AtlasStreamConsumerBacklog` | pending >1,000 for 10m | [Consumer backlog](#consumer-backlog) |
| `AtlasStreamDeadLetters` | any increase in 10m | [Dead letters](#dead-letters) |
| `AtlasStreamWorkerRestarts` | >3 restarts in 10m | [Worker restarts](#worker-restarts) |
| `AtlasStreamEndToEndSlow` | p95 >30s for 10m | [Slow pipeline](#slow-pipeline) |

## AtlasStreamDown

Prometheus cannot scrape the API. Confirm whether the process, the network, or the
scrape target is at fault.

1. Check the process and port:

   ```bash
   docker compose ps api
   docker compose logs --tail=300 api
   curl -i --max-time 3 http://localhost:8080/health
   ```

2. If the container is restarting, read the exit reason and the last panic or
   configuration error. A bad `ATLAS_*` value prevents startup by design; fix the
   environment rather than bypassing validation.

3. If the API is healthy but Prometheus reports down, check that Prometheus can
   resolve `api:8080` on the compose network and that the scrape configuration
   was not edited. `up == 0` is a scrape failure, not necessarily an application
   failure.

4. Restart only after collecting logs: `docker compose restart api`. Existing
   durable events remain in JetStream and PostgreSQL. In-flight deliveries are
   redelivered after `AckWait`; duplicates are handled idempotently.

5. If the database or broker is also down, restore dependencies first:
   `docker compose up -d postgres nats`, then wait for `/ready`.

## High API error rate

The five-minute 5xx ratio is above 5%. First separate client errors from server
errors and dependency failures.

```bash
curl -sS http://localhost:8080/metrics \
  | grep -E 'atlas_api_requests_total|atlas_api_errors_total|atlas_db_errors_total'
curl -sS http://localhost:8080/ready
docker compose logs --tail=300 api | grep -Ei '"level":"(ERROR|WARN)"|level=(ERROR|WARN)'
```

Common causes and responses:

- **`503 database_unavailable` with `Retry-After`**: a failure-lab database fault
  is active. Open the failure-lab state and stop it, or wait for expiry. Do not
  restart the API just to clear a timed fault.
- **`503 not_ready` / readiness database failure**: PostgreSQL is unreachable or
  saturated. Check `docker compose ps postgres`, `pg_isready`, connection limits,
  and `pg_stat_activity`.
- **`503 publish_unavailable`**: the event is stored but JetStream publish failed.
  The reconciler will republish it. Check NATS health and the
  `reconciler republished events` log; advise clients to retry with the same ID.
- **`500 internal_error`**: inspect the request ID in the logs. This is a bug or an
  unhandled dependency error, not a normal backpressure signal.
- **`429`**: per-key rate limiting or quota exhaustion when authentication is on,
  or per-IP limiting when it is off. This is not counted in the 5xx alert. Inspect
  the response `code` (`rate_limited` or `quota_exceeded`) and `Retry-After`;
  adjust the caller or policy, do not disable limits globally.

## Authentication and tenant failures

| Symptom | Check |
| --- | --- |
| `401 unauthorized` | Missing/malformed `Authorization` or `X-API-Key`; key not present in the loaded file; API started without the intended keys file. |
| `404 not_found` on a known ID | The event belongs to another tenant. This is intentional. Confirm the key’s `tenant` and the event row. |
| `409 id_conflict` | The UUID exists for a different payload, possibly in another tenant. Do not retry with the same ID; generate a new one or use the original payload. |
| `429 rate_limited` | Per-key token bucket. Aggregate limits are per API replica because buckets are process-local. |
| `429 quota_exceeded` | Daily admission quota. `details` reports `limit`, `used`, and `window`. The counter is soft under concurrency, and duplicate IDs do not consume quota. |
| Worker-only `404` | The process has `ATLAS_ROLE=worker`; public API routes are not mounted. Use health/metrics or an API replica. |

Keys are hashed at startup and are not reloaded afterward. After editing the keys
file, roll the API replicas, verify one old/new key, and only then remove old keys.
Never paste a token into a ticket or log; rotate it if it was exposed.

## API replica loss

In Compose HA, Caddy balances across the DNS records for `api`. Without an active
health-check block, it retries another upstream when a dial fails; the killed
replica disappears from DNS and the surviving replica serves traffic. In Kubernetes,
the readiness probe gates endpoints, so a failing replica is removed from the
Service before it receives new requests.

```bash
docker compose -f compose.yaml -f compose.ha.yaml ps api
docker compose -f compose.yaml -f compose.ha.yaml logs --tail=100 api
for i in $(seq 1 20); do curl -s -o /dev/null -w '%{http_code}\n' http://localhost:8090/ready; done | sort | uniq -c
```

Do not restart both API replicas at once during an incident. Finish one rollout,
confirm `/ready`, then roll the next. Existing accepted events remain durable in
PostgreSQL and JetStream.

## Slow API

Sustained p95 above two seconds usually means database time, not Go CPU.

```bash
curl -sS http://localhost:8080/metrics \
  | grep -E 'atlas_db_operation_duration_seconds|atlas_api_request_duration_seconds'
docker exec -it atlasstream-postgres-1 psql -U atlas -d atlasstream -c \
  "SELECT pid, state, wait_event_type, wait_event, now()-query_start AS age, left(query,120) FROM pg_stat_activity WHERE datname='atlasstream' ORDER BY age DESC;"
```

Check for:

- Long-running spatial queries or missing GiST indexes after an ad-hoc migration.
- Connection-pool exhaustion (`ATLAS_DB_MAX_CONNS`) with many waiting requests.
- Disk pressure or checkpoint stalls.
- A failure-lab `db_slow` fault, which deliberately adds 400 ms per store call.

Do not raise the pool size blindly; verify PostgreSQL has capacity first. If the
load is legitimate and sustained, scale the database or introduce read replicas
for dashboard queries. The current repository does not implement read splitting.

## Consumer backlog

`atlas_jetstream_pending` is the number of messages the durable consumer has not
delivered or acknowledged. `atlas_queue_depth` is only the in-process buffer.

```bash
curl -sS http://localhost:8080/metrics \
  | grep -E 'atlas_(jetstream_pending|jetstream_ack_pending|queue_depth|worker_busy|workers|workers_paused|consumer_fetches_disabled)'
curl -sS http://localhost:8080/api/v1/system/overview
```

Triage in this order:

1. **Is a fault active?** `queue_saturation` pauses workers while fetches continue;
   `consumer_interruption` pauses fetches. Stop the lab fault with the control
   endpoint and watch the backlog drain.
2. **Are workers alive?** `atlas_workers` should match configuration and
   `atlas_worker_busy` should move. A flat zero with a growing queue suggests all
   workers are blocked or the gate is closed.
3. **Is the database slow?** Check `atlas_db_operation_duration_seconds` and
   PostgreSQL activity. Processing holds an in-flight delivery until the database
   work completes or the processing timeout fires.
4. **Is NATS healthy?** Check `docker compose ps nats`, the JetStream monitoring
   endpoint (`http://localhost:8222/jsz`), and API `jetstream fetch failed` logs.
5. **Is ingestion outrunning capacity?** Compare ingest rate with processed rate
   and worker saturation. Shed load at the edge or add processing capacity only
   after confirming the database can absorb it.

Recovery is automatic when the cause clears. Do not purge the stream to make the
number smaller; that discards durable work. If messages are poison, handle them
through the dead-letter path instead.

## Dead letters

A dead letter means an event exhausted its attempts or had a non-retryable
payload/shape error. The durable record is in `dead_letters`; a copy is published
to `ATLAS_DEAD_LETTERS`.

```bash
docker exec -it atlasstream-postgres-1 psql -U atlas -d atlasstream -c \
  "SELECT event_id, subject, attempts, reason, created_at FROM dead_letters ORDER BY created_at DESC LIMIT 20;"
docker run --rm --network atlasstream_default natsio/nats-box:latest \
  nats --server nats://nats:4222 stream view ATLAS_DEAD_LETTERS
```

Before replaying, answer:

- Is the reason a bad payload (schema, missing field, invalid event type)? Fix the
  producer; replaying unchanged will dead-letter again.
- Is it transient (database outage, timeout) that has since cleared? Replay is
  appropriate.
- Is the event itself invalid and unrecoverable? Keep the dead letter for audit and
  document the decision; do not delete evidence.

Replay known-good IDs through the authenticated admin endpoint:

```bash
curl -sS -X POST http://localhost:8080/api/v1/admin/replay \
  -H "Authorization: Bearer $ATLAS_ADMIN_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"event_ids":["<uuid>"]}'
```

The endpoint clears enrichment, resets the event for processing, and republishes
it. It reports `matched`, `published`, and `failed`. A non-zero `failed` means the
broker was unavailable; retry after `/ready` is green.

## Worker restarts

Workers are supervised. More than three restarts in ten minutes means something is
repeatedly terminating them, usually a panic or a repeated invariant violation.

```bash
docker compose logs --tail=500 api | grep -E 'worker (terminated|panic)|restarting'
curl -sS http://localhost:8080/metrics | grep atlas_worker_restarts_total
```

A single restart during a failure-lab `worker_termination` experiment is expected.
Repeated restarts without the lab active should be treated as a code defect:
capture the panic value, the event type, and the request/event ID, then reproduce
in a test. Do not simply increase `ATLAS_WORKERS`; that hides the cause and adds
more failing goroutines.

## Slow pipeline

End-to-end p95 above 30 seconds means accepted events are waiting too long for
enrichment. It is usually the same cause as a backlog.

1. Compare `atlas_jetstream_pending`, `atlas_worker_busy`, and DB latency.
2. Check for a paused worker/consumer gate or an active database fault.
3. Inspect processing-timeout failures; a timeout is retried, and repeated
   timeouts eventually dead-letter.
4. Inspect the longest events in the dashboard detail view and the structured logs
   for the corresponding event ID.
5. If the queue is clear and workers are idle but end-to-end latency is still high,
   suspect timestamp skew between producer and API hosts. All timestamps are UTC,
   but clocks must still be synchronized.

## Failure laboratory recovery

The lab is disabled by default. If an operator enabled it:

```bash
curl -sS http://localhost:8080/api/v1/admin/failure-lab \
  -H 'Authorization: Bearer <failure-lab-token>'
curl -sS -X POST http://localhost:8080/api/v1/admin/failure-lab/stop \
  -H 'Authorization: Bearer <failure-lab-token>'
```

Continuous faults also expire on their own. Restarting the API clears all faults
because they are process-local. Never expose the failure-lab token or control
plane to an untrusted network, and never enable it in production.

## Reference geography

Production deployments should import their own WGS84 neighborhood polygons
and point assets instead of the Seattle demo seed:

```bash
go run ./cmd/atlasstream geo-import \
  --neighborhoods ./path/to/neighborhoods.geojson \
  --assets ./path/to/assets.geojson
```

The command validates the full catalog, applies pending migrations, and upserts
all features in one transaction. It never deletes features that are absent from
the file. Back up PostgreSQL before the first import, and remember that changing
a polygon does not retroactively re-enrich processed events; replay those events
if needed. See [geography.md](geography.md) for the format and semantics.

## Database recovery and the outbox

Accepted events are inserted with `published_at = NULL`. The reconciler publishes
rows older than `ATLAS_STALE_PUBLISH_AFTER` and marks them published. This is the
outbox-lite mechanism that covers a crash between the database commit and the
broker publish.

If events stay `accepted` with no consumer progress:

```bash
docker exec -it atlasstream-postgres-1 psql -U atlas -d atlasstream -c \
  "SELECT status, count(*), min(received_at), max(received_at) FROM events GROUP BY status;"
docker compose logs api | grep -i reconcil
curl -sS http://localhost:8080/api/v1/system/overview
```

A sustained reconciler failure with a healthy database usually means NATS is
unreachable or the stream/consumer was deleted. Recreate missing streams by
restarting the API (the broker package ensures them on startup), then confirm the
reconciler log line and `/ready`.

### Backup and restore

The repository provides logical backup wrappers and a Compose `ops` profile:

```bash
make backup
make restore BACKUP=backups/atlasstream-<timestamp>.dump ATLAS_RESTORE_CONFIRM=restore
```

The restore command is destructive and refuses to run without the confirmation
variable. On Windows, use `scripts/backup.ps1` and `scripts/restore.ps1 -Force`.
The Kubernetes CronJob writes `pg_dump` files to a PersistentVolumeClaim.

This is not point-in-time recovery. There is no WAL archiving, no off-host copy, and
no automatic restore verification in production. Treat the output path as part of
the backup system you must operate. Test a restore into a scratch database before
relying on it. Restoring only PostgreSQL while keeping an old JetStream backlog can
cause duplicate deliveries; terminal-state checks make the effects safe, but expect
redelivery and duplicate acknowledgements in the logs.

### Retention

Workers delete terminal event and dead-letter rows older than the configured ages,
in batches, under an advisory lock. Check the effective values and the oldest rows:

```bash
docker exec -it atlasstream-postgres-1 psql -U atlas -d atlasstream -c \
  "SELECT status, count(*), min(received_at), max(received_at) FROM events GROUP BY status;"
docker exec -it atlasstream-postgres-1 psql -U atlas -d atlasstream -c \
  "SELECT count(*), min(created_at), max(created_at) FROM dead_letters;"
```

Never “fix” retention by deleting `accepted`, `processing`, or `failed` rows. Those
are work in progress or evidence. If a retention pass is running long, inspect
locks and batch size before disabling it.

### Migrations and rollback

Startup applies embedded migrations under an advisory lock. To inspect or roll back:

```bash
./bin/atlasstream migrate-down 1 --yes
./bin/atlasstream migrate-down all --yes
```

Down migrations are destructive and should be rehearsed on a restored copy. Rolling
back `0003_key_quota` drops key attribution and its index; `0002_tenancy` drops
tenant columns and indexes; `0001_init` drops the event, enrichment, asset, and
neighborhood tables. Take a backup first. There is
no online expand/contract automation yet.

## Security notes

- Set `ATLAS_AUTH_MODE=api_key` and `ATLAS_AUTH_KEYS_FILE` for any shared or public
  deployment. Production API roles refuse `none` unless the explicit insecure
  override is set.
- Mount the keys file read-only. Do not bake tokens into images, the frontend, or
  Compose environment values. The repository example token is public and local-only.
- Set `ATLAS_ADMIN_TOKEN` only when replay is needed; an empty token leaves the
  replay route unregistered (`404`).
- Set a strong, unique `ATLAS_FAILURE_LAB_TOKEN`, keep the lab disabled, and bind
  the admin surface behind a trusted network. Never enable it in production.
- Terminate TLS at a trusted ingress or configure `ATLAS_TLS_CERT_FILE` and
  `ATLAS_TLS_KEY_FILE`. Do not send API keys over plaintext outside localhost.
- Keep PostgreSQL and NATS ports off public interfaces. The Compose file publishes
  them for local development only.
- Credentials in `.env` are for local development. Use a secret manager for shared
  or production environments. API keys are loaded at startup; plan rolling restarts
  for rotation.
- Tenant isolation is enforced in store queries, not by PostgreSQL RLS. Protect the
  database credentials as strictly as the API keys.

## Capacity notes

- API workers and database pool size are independent knobs. Raising workers without
  database capacity increases contention and retries.
- The in-process queue is bounded; JetStream is the durable buffer. A full queue
  stops fetches rather than consuming unbounded memory.
- Two API and two worker replicas remove the single-process failure observed in the
  documented exercises. They do not provide database or broker high availability,
  and they do not make a host failure harmless.
- Load tests reached an 800 rps target with 24,000/24,000 accepted and a 1,000 rps
  target with 30,000/30,000 accepted on one Windows/Docker Desktop host. These are
  observations, not a capacity guarantee. See [load-testing.md](load-testing.md).
- Rate-limit buckets and failure-lab state are per process. Aggregate behavior
  across replicas differs from a single process.

## After an incident

Capture the timeline, affected request/event IDs, the relevant metric snapshots,
and the recovery action. Add a regression test for any code or configuration cause
that could recur. Do not close the incident on a restart alone if the underlying
cause is unknown.
