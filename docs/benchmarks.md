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
- Repository: `fetachino/atlasstream`, commit `6f3189a`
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
| `BenchmarkProcessDelivery` | 4,688 | 4,647–4,733 | 1,307 | 15 |
| `BenchmarkValidateCreateEventInput` | 1,089 | 537–1,134 | 144 | 2 |
| `BenchmarkParseEventType` | 58.5 | 32.6–71.9 | 0 | 0 |
| `BenchmarkIngestPersistPublish` | 6,282 | 6,020–6,568 | 1,606 | 12 |

### Raw run summary

```text
BenchmarkProcessDelivery-24            242106   4733 ns/op   1307 B/op   15 allocs/op
BenchmarkProcessDelivery-24            270426   4688 ns/op   1307 B/op   15 allocs/op
BenchmarkProcessDelivery-24            255102   4647 ns/op   1307 B/op   15 allocs/op
BenchmarkProcessDelivery-24            270573   4655 ns/op   1307 B/op   15 allocs/op
BenchmarkProcessDelivery-24            251230   4723 ns/op   1307 B/op   15 allocs/op

BenchmarkValidateCreateEventInput-24  2304740    537.3 ns/op    144 B/op    2 allocs/op
BenchmarkValidateCreateEventInput-24  1969750    833.4 ns/op    144 B/op    2 allocs/op
BenchmarkValidateCreateEventInput-24  1000000   1134 ns/op      144 B/op    2 allocs/op
BenchmarkValidateCreateEventInput-24  1000000   1098 ns/op      144 B/op    2 allocs/op
BenchmarkValidateCreateEventInput-24  1000000   1089 ns/op      144 B/op    2 allocs/op

BenchmarkParseEventType-24           15164880     70.03 ns/op     0 B/op    0 allocs/op
BenchmarkParseEventType-24           33494758     33.20 ns/op     0 B/op    0 allocs/op
BenchmarkParseEventType-24           35545339     58.54 ns/op     0 B/op    0 allocs/op
BenchmarkParseEventType-24           19449008     71.91 ns/op     0 B/op    0 allocs/op
BenchmarkParseEventType-24           36810102     32.62 ns/op     0 B/op    0 allocs/op

BenchmarkIngestPersistPublish-24      193446   6568 ns/op   1606 B/op   12 allocs/op
BenchmarkIngestPersistPublish-24      198177   6142 ns/op   1606 B/op   12 allocs/op
BenchmarkIngestPersistPublish-24      195620   6282 ns/op   1606 B/op   12 allocs/op
BenchmarkIngestPersistPublish-24      173116   6020 ns/op   1606 B/op   12 allocs/op
BenchmarkIngestPersistPublish-24      189783   6295 ns/op   1606 B/op   12 allocs/op
```

## Interpretation

- Event-type parsing is allocation-free. Validation is dominated by UUID generation
  and attribute normalization and allocates twice per event.
- Engine delivery handling is the heaviest single-event path measured here because
  it decodes and validates the canonical message, checks terminal state, and writes
  through the store interface. The 4.7 µs figure is CPU work only; one PostGIS
  `BeginProcessing` query will dominate real latency.
- The ingest benchmark exercises the persist-before-publish contract but not network
  I/O. Its allocation profile includes the canonical event and attributes.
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
