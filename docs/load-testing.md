# Load testing

AtlasStream includes a small HTTP load generator that depends only on the public
API contract. It is suitable for smoke tests, regression checks, and capacity
conversations, but it is not a replacement for a distributed load test.

## What is measured

`cmd/loadgen` sends `POST /api/v1/events` at a target rate, using a fixed number of
concurrent HTTP workers. It records status classes, transport failures, achieved
throughput, and p50/p95/p99/max response latency. It checks `/health` before
starting unless `-skip-health` is set.

The measured latency is the HTTP response time for ingestion, not the time until
the event is processed. A `202` means the event is durably accepted and published.
Processing happens asynchronously in the worker pool; use the API summary or
Prometheus metrics to observe the backlog after the run.

## Run it

From the repository root:

```bash
go run ./cmd/loadgen \
  -url http://localhost:8080 \
  -rate 50 \
  -duration 20s \
  -concurrency 20 \
  -source loadtest
```

Or use the wrapper:

```bash
./scripts/loadtest.sh
```

PowerShell:

```powershell
./scripts/loadtest.ps1
```

Useful flags:

| Flag | Default | Meaning |
| --- | --- | --- |
| `-url` | `$ATLAS_API_URL` or `http://localhost:8080` | API base URL. |
| `-rate` | 20 | Target requests per second. |
| `-duration` | 30s | Intended run duration. |
| `-count` | 0 | Exact request count; overrides duration. |
| `-concurrency` | 16 | Concurrent in-flight requests. |
| `-timeout` | 10s | Per-request timeout. |
| `-source` | `loadgen` | Source prefix; a random run suffix is appended. |
| `-json` | false | Emit a machine-readable report. |
| `-skip-health` | false | Skip preflight `/health`. |

Each run uses a unique source such as `loadtest-6b34e6bd`, so its events can be
identified and removed without touching other data.

## Measured result

The following run was executed against a local API with PostgreSQL/PostGIS and
NATS JetStream running in Docker on the same Windows host. The API was not
containerized for this run, and no failure was active.

### Environment

- CPU: 13th Gen Intel Core i7-13700F, 16 cores / 24 logical processors
- Memory: 31.7 GiB
- OS: Windows 11 Home, build 26300
- Go: go1.27.4 windows/amd64
- API: local binary, 8 workers, queue capacity 256, default 200 rps/IP rate limit
- Database: PostgreSQL 16 + PostGIS 3.4 in Docker, local connection
- Broker: NATS 2.10 JetStream in Docker, local connection
- Existing data: 72 seeded Seattle events

### Command

```bash
go run ./cmd/loadgen \
  -url http://127.0.0.1:8081 \
  -rate 50 \
  -duration 20s \
  -concurrency 20 \
  -source loadtest \
  -json
```

### Results

```json
{
  "planned": 1000,
  "completed": 1000,
  "created": 1000,
  "duplicates": 0,
  "failed": 0,
  "transport_errors": 0,
  "statuses": {"202": 1000},
  "duration_seconds": 20.149,
  "throughput_rps": 49.63,
  "latency_ms": {
    "p50": 10.14,
    "p95": 44.51,
    "p99": 65.90,
    "max": 174.26
  }
}
```

The target rate was 50 requests/second; achieved ingress throughput was 49.63
requests/second. Every request returned `202` and there were no transport or
application errors.

After the generator finished, the pipeline had already drained the 1,000 new
events without operator action: the first database-backed summary poll, 0.2 seconds
after the final response, showed all 1,072 events (`72` seed + `1,000` load) in
`processed`. That poll reported a p95 processing latency of 2.25 seconds across the
mixed set. The drain observation is not a separately controlled benchmark; the seed
events were backfilled through the reconciler and inflate the processing-latency mix.

### What this does not show

- It is not a saturation test. 50 rps is well below the configured 200 rps/IP
  limit and did not establish a maximum sustainable ingest rate.
- It is single-host, loopback, no TLS, and no WAN latency. A remote client and a
  managed database will produce different numbers.
- It does not exercise multi-instance contention, connection-pool exhaustion, or
  broker failover.
- It does not measure MapLibre rendering, browser memory, or Web Vitals.
- A 20-second run is too short to expose slow leaks, long GC pauses, or storage
  growth. Do not treat it as a soak test.

## Interpreting outcomes

| Result | Meaning |
| --- | --- |
| `202` | New event stored and published. |
| `200` | Idempotent duplicate; identical event already existed. |
| `400` / `409` / `429` | Invalid input, ID conflict, or rate limit. The generator exits nonzero on 4xx/5xx. |
| `503` | Broker or database temporarily unavailable. Check `/ready` and retry. |
| transport error | Connection refused, reset, timeout, or TLS failure. |

The generator exits nonzero if any request fails with a non-2xx status or a
transport error, so it can be used as a CI smoke test at a low rate:

```bash
go run ./cmd/loadgen -rate 5 -count 50 -concurrency 4
```

## Before you test a high rate

- Stay below `ATLAS_RATE_LIMIT_PER_SECOND`, or set it to `0` during an isolated
  benchmark. Do not disable the limit in a shared environment.
- Make sure PostgreSQL and NATS are healthy first: `curl -sS http://localhost:8080/ready`.
- Run on an otherwise idle machine. Docker Desktop resource limits are part of the
  system under test.
- Use a disposable database or a source prefix you can identify. The generator
  creates real events and they are processed normally.
- Watch `atlas_jetstream_pending`, `atlas_queue_depth`, and
  `atlas_events_processed_total` during the run. A clean HTTP result with a growing
  backlog means ingestion is outrunning processing.

## Related evidence

- CPU-level microbenchmarks and their methodology: [benchmarks.md](benchmarks.md)
- Failure and recovery walkthroughs: [failure-lab.md](failure-lab.md)
- Alert conditions for backlog and latency: `deploy/prometheus/alerts.yml`
