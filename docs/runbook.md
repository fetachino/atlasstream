# Operations runbook

This runbook covers the local/compose deployment and the failure modes the
repository is designed to demonstrate. It is a starting point for a real
on-call rotation, not a substitute for environment-specific procedures.

AtlasStream is currently a single API process backed by PostgreSQL/PostGIS and a
durable JetStream consumer. Treat the database and the stream as the durable
system of record; the API process is disposable.

## First five minutes

```bash
docker compose ps
curl -sS http://localhost:8080/health
curl -sS http://localhost:8080/ready
docker compose logs --tail=200 api
curl -sS http://localhost:8080/metrics | grep -E 'atlas_(jetstream_pending|queue_depth|worker_busy|events_dead_lettered_total)'
```

Also open the dashboard and Grafana if the observability profile is running:

- Dashboard: `http://localhost:3000` (compose `web` service)
- Grafana: `http://localhost:3001` (observability profile; credentials from the environment)
- Prometheus: `http://localhost:9090` (observability profile)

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
- **`429`**: per-IP rate limiting. This is not counted in the 5xx alert. Adjust the
  caller or the documented limit; do not disable the limit globally.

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

The compose demo does not include automated backups. For a real deployment, back up
PostgreSQL with `pg_dump` or continuous archiving and treat the JetStream volume as
durable but rebuildable from the outbox. A simple logical backup:

```bash
docker exec atlasstream-postgres-1 pg_dump -U atlas -d atlasstream -Fc > atlasstream.dump
docker exec -i atlasstream-postgres-1 pg_restore -U atlas -d atlasstream --clean --if-exists < atlasstream.dump
```

Test restores on a separate database. Restoring only the database while keeping an
old JetStream backlog can cause duplicate deliveries; the engine's idempotency
guard makes that safe, but expect duplicate acknowledgements in the logs.

## Security notes

- Set `ATLAS_ADMIN_TOKEN` only when replay is needed; an empty token leaves the
  replay route unregistered (`404`).
- Set a strong, unique `ATLAS_FAILURE_LAB_TOKEN`, keep the lab disabled, and bind
  the admin surface behind a trusted network or reverse proxy.
- The API itself has no TLS. Terminate TLS at a reverse proxy in any non-local
  deployment.
- Keep PostgreSQL and NATS ports off public interfaces. The compose file publishes
  them for local development only.
- Credentials in `.env` are for local development. Use a secret manager for shared
  or production environments.

## Capacity notes

- API workers and database pool size are independent knobs. Raising workers without
  database capacity increases contention and retries.
- The in-process queue is bounded; JetStream is the durable buffer. A full queue
  stops fetches rather than consuming unbounded memory.
- A single API process is a single point of failure. The durable consumer and
  idempotent writes make a restart safe, but they do not provide high availability.
- Horizontal API scaling has not been load-tested in this repository. Do not claim
  linear scaling without measuring it.

## After an incident

Capture the timeline, affected request/event IDs, the relevant metric snapshots,
and the recovery action. Add a regression test for any code or configuration cause
that could recur. Do not close the incident on a restart alone if the underlying
cause is unknown.
