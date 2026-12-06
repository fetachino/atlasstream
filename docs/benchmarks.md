# Benchmarks

AtlasStream publishes microbenchmarks for the CPU-bound parts of the pipeline. They
are intentionally small, repeatable, and separated from end-to-end load tests. The
numbers below are observations from one machine, not capacity guarantees.

## What these benchmarks measure

| Benchmark | Path under test |
| --- | --- |
| `BenchmarkValidateCreateEventInput` | Normalization and validation of a complete create-event input, including UUID generation and attribute validation. |
| `BenchmarkParseEventType` | Closed-set event-type parsing. |
| `BenchmarkIngestPersistPublish` | Ingest service with an in-memory fake store/publisher: validation, event construction, persist-before-publish ordering, and publish bookkeeping. |
| `BenchmarkProcessDelivery` | Engine delivery handling with in-memory store and consumer fakes: message decoding, validation, dedupe/terminal checks, enrichment calls, and acknowledgement. |

The fakes isolate pipeline CPU and allocation behavior. They do not measure
PostgreSQL, PostGIS, JetStream, HTTP, or client latency.

## Environment

- OS: Microsoft Windows 11 Home, build 26300
- CPU: 13th Gen Intel Core i7-13700F, 16 cores / 24 logical processors
- Memory: 31.7 GiB visible
- Go: go1.27.4 windows/amd64
- `GOMAXPROCS`: default (24, one per logical processor)
- Repository: `fetachino/atlasstream`, v0.2.0 development tree
- Run date: 2026-12-05, UTC
- No CPU pinning, no real-time priority, no background load intentionally introduced.

Windows scheduling and thermal state add variance. Five independent runs are used
and the median is reported alongside the observed range.

## Command

```bash
go test -run '^$' -bench . -benchmem -count=5 \
  ./internal/engine ./internal/domain ./internal/ingest
```

`make bench` runs the same command from the repository root.

## Results

| Benchmark | Median ns/op | Observed range | B/op | allocs/op |
| --- | ---: | ---: | ---: | ---: |
| `BenchmarkProcessDelivery` | 4,993 | 4,835–5,781 | 1,339 | 15 |
| `BenchmarkValidateCreateEventInput` | 614.4 | 522.8–645.1 | 144 | 2 |
| `BenchmarkParseEventType` | 32.21 | 31.96–40.84 | 0 | 0 |
| `BenchmarkIngestPersistPublish` | 3,751 | 3,620–4,831 | 1,670 | 12 |

### Raw run summary

```text
BenchmarkProcessDelivery-24            258123   4835 ns/op   1339 B/op   15 allocs/op
BenchmarkProcessDelivery-24            273468   5357 ns/op   1339 B/op   15 allocs/op
BenchmarkProcessDelivery-24            227601   5781 ns/op   1339 B/op   15 allocs/op
BenchmarkProcessDelivery-24            246475   4945 ns/op   1339 B/op   15 allocs/op
BenchmarkProcessDelivery-24            239198   4993 ns/op   1339 B/op   15 allocs/op

BenchmarkValidateCreateEventInput-24  2202266    614.4 ns/op    144 B/op    2 allocs/op
BenchmarkValidateCreateEventInput-24  2118194    522.8 ns/op    144 B/op    2 allocs/op
BenchmarkValidateCreateEventInput-24  2261636    535.2 ns/op    144 B/op    2 allocs/op
BenchmarkValidateCreateEventInput-24  2207114    639.2 ns/op    144 B/op    2 allocs/op
BenchmarkValidateCreateEventInput-24  1859208    645.1 ns/op    144 B/op    2 allocs/op

BenchmarkParseEventType-24           35813090     32.21 ns/op     0 B/op    0 allocs/op
BenchmarkParseEventType-24           35904278     32.52 ns/op     0 B/op    0 allocs/op
BenchmarkParseEventType-24           39989601     31.96 ns/op     0 B/op    0 allocs/op
BenchmarkParseEventType-24           36825630     32.19 ns/op     0 B/op    0 allocs/op
BenchmarkParseEventType-24           39639151     40.84 ns/op     0 B/op    0 allocs/op

BenchmarkIngestPersistPublish-24      314414   3749 ns/op   1670 B/op   12 allocs/op
BenchmarkIngestPersistPublish-24      353138   3714 ns/op   1670 B/op   12 allocs/op
BenchmarkIngestPersistPublish-24      305910   3620 ns/op   1670 B/op   12 allocs/op
BenchmarkIngestPersistPublish-24      345362   4831 ns/op   1670 B/op   12 allocs/op
BenchmarkIngestPersistPublish-24      321333   3751 ns/op   1670 B/op   12 allocs/op
```

## Interpretation

- Event-type parsing is allocation-free. Validation is dominated by UUID generation
  and attribute normalization and allocates twice per event.
- Engine delivery handling is the heaviest single-event path measured here because
  it decodes and validates the canonical message, checks terminal state, and writes
  through the store interface. The 5.0 µs figure is CPU work only; one PostGIS
  `BeginProcessing` query will dominate real latency.
- The ingest benchmark exercises the persist-before-publish contract but not network
  I/O. Its allocation profile includes the canonical event and attributes. The median
  moved between runs because Windows scheduling dominates this short path; treat the
  range, not a single run, as the observation.
- The validation range is wide because the benchmark is short and Windows scheduling
  varies. The median is more useful than either extreme.

## What is not measured

- **Database throughput and query latency.** Not benchmarked here. The integration
  tests verify correctness, and the dashboard/load generator expose real API latency,
  but no controlled PostGIS benchmark suite is included.
- **JetStream publish/fetch throughput.** Not benchmarked. The integration test proves
  dedupe, NAK redelivery, and acknowledgement semantics, not throughput.
- **HTTP server throughput.** The load generator measures it end-to-end against a
  running instance; results depend on the machine, database, pool size, and rate
  limit. See [load testing](load-testing.md).
- **Client rendering performance and Web Vitals.** Not measured in this repository.
- **Production capacity.** None of these numbers should be used to size a deployment
  without a representative load test against the intended hardware and database.

## Reproducing responsibly

1. Use an otherwise idle machine.
2. Run `make bench` three times if comparing changes; compare medians, not one run.
3. Record Go version, OS, CPU, and commit alongside any number you publish.
4. Do not compare results across different CPU architectures or power modes.
