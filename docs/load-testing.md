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
| `-api-key` | `$ATLAS_API_KEY` or empty | Adds `Authorization: Bearer` to each ingestion request. |
| `-json` | false | Emit a machine-readable report. |
| `-skip-health` | false | Skip preflight `/health`. |

Each run uses a unique source such as `loadtest-6b34e6bd`, so its events can be
identified and removed without touching other data. If the API requires keys, pass
`-api-key "$ATLAS_API_KEY"` or export `ATLAS_API_KEY`; the preflight `/health`
request is intentionally unauthenticated.

## Measured result

The following runs were executed against the active-active Compose stack:
two API replicas and two workers behind Caddy, with PostgreSQL/PostGIS and NATS
JetStream in Docker on the same Windows host. API-key authentication was enabled.
A dedicated benchmark key had its request limit raised to 1,000 rps and no daily
quota; this was a test policy, not the default key policy. No failure was active.

### Environment

- CPU: 13th Gen Intel Core i7-13700F, 16 cores / 24 logical processors
- Memory: 31.7 GiB
- OS: Windows 11 Home, build 26300
- Go: go1.27.4 windows/amd64
- Edge: Caddy in Docker, plain HTTP on a loopback-published port
- API: two containerized replicas, 8 workers each, queue capacity 256
- Workers: two containerized replicas, 8 processing workers each
- Database: PostgreSQL 16 + PostGIS 3.4 in Docker, local connection
- Broker: NATS 2.10 JetStream in Docker, local connection
- Existing data: the 72 seeded events plus events from earlier exercises

### Sustained run

```bash
go run ./cmd/loadgen \
  -url http://localhost:8090 \
  -rate 400 \
  -duration 60s \
  -concurrency 48 \
  -source bench-400-auth \
  -api-key "$ATLAS_BENCH_KEY" \
  -json
```

### Results

```json
{
  "planned": 24000,
  "completed": 24000,
  "created": 24000,
  "duplicates": 0,
  "failed": 0,
  "transport_errors": 0,
  "statuses": {"202": 24000},
  "duration_seconds": 62.118,
  "throughput_rps": 386.36,
  "latency_ms": {
    "p50": 11.244,
    "p95": 24.224,
    "p99": 44.657,
    "max": 387.339
  }
}
```

Every request returned `202`, and all 24,000 events reached `processed`. A direct
SQL percentile query over those events measured ingestion-to-processed latency:

| Pipeline latency | p50 | p95 | p99 | max |
| --- | ---: | ---: | ---: | ---: |
| 400 rps sustained run | 112.19 ms | 165.87 ms | 342.38 ms | 2,010.78 ms |

The target was 400 requests/second and the generator achieved 386.36. The gap is
producer scheduling on the same loaded host, not an API rejection; all planned
requests completed. The max pipeline latency includes reconciler and worker startup
effects at the beginning of the run.

### Rate probes

The same stack was probed at higher targets for 30 seconds each. These are
observations, not a capacity certification.

| Target rps | Achieved rps | Accepted | HTTP p50 | HTTP p95 | HTTP p99 | Processed | Pipeline p95 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 200 | 194.9 | 12,000/12,000 | 11.68 ms | 23.46 ms | 35.63 ms | 12,000/12,000 | 318.88 ms |
| 400 | 386.36 | 24,000/24,000 | 11.24 ms | 24.22 ms | 44.66 ms | 24,000/24,000 | 165.87 ms |
| 600 | 573.45 | 18,000/18,000 | 12.19 ms | 29.76 ms | 54.92 ms | 18,000/18,000 | 137.54 ms |
| 800 | 761.93 | 24,000/24,000 | 8.96 ms | 26.92 ms | 67.62 ms | 24,000/24,000 | 122.93 ms |
| 1,000 | 939.69 | 30,000/30,000 | 9.88 ms | 50.31 ms | 89.63 ms | 30,000/30,000 | 182.71 ms |

Pipeline p95 is the SQL percentile for that run's events. The 200 rps row used the
same two-replica layout before authentication was enabled; later rows used the
benchmark key. The pipeline p95 moved from 319 ms in the first warm-up run to 123–183 ms in later
runs. That is likely a warm-cache and steady-state effect after restarts, not
evidence that higher load is faster in general.

A separate 500 rps single-IP probe with the default 200 rps/IP limiter produced
6,884 `202` responses and 8,116 `429` responses. All 6,884 accepted events were
processed. That run demonstrates the limiter, not processing capacity.

### Failover exercise

Two exercises were run against the same active-active layout:

1. One API replica was killed while `/ready` was polled. 20/20 probes returned
   `200`; the maximum observed probe latency was 53 ms.
2. One worker replica was killed during a 100 rps, 20-second run. All 2,000
   requests were accepted, all 2,000 events were later `processed`, and HTTP p95
   was 29.5 ms. Pipeline p50 was 214.95 ms and p95 was 568.14 ms; the maximum was
   31.5 seconds while the surviving worker drained the queued work.

The killed worker's in-flight message was redelivered by JetStream. The database's
terminal-state check made the redelivery safe. These exercises do not cover a
database failover, a NATS cluster election, a network partition, or a full host loss.

At the 1,000 rps target the generator achieved 939.69 rps, so the probe is close to
the point where the host or generator stops keeping up. It is not a measured
ceiling; a longer run or different payload mix would move it.

### What this does not show

- It is single-host and loopback. A remote client, TLS handshake, WAN, and managed
  database will produce different numbers.
- The host also runs Docker Desktop, the load generator, and the dashboard. The
  generator competes for CPU with the system under test.
- It does not establish a maximum sustainable rate. The 800 rps probe succeeded,
  but a longer run or a larger payload could expose a different bottleneck.
- It does not measure MapLibre rendering, browser memory, or Web Vitals.
- A 30–60 second run is too short to expose slow leaks, long GC pauses, or storage
  growth. Do not treat it as a soak test.
- The benchmark key's 1,000 rps limit is not a recommended production policy.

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
