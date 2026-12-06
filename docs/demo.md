# Demo walkthrough

**Duration:** 1:27. **Recording:** AtlasStream v0.2.0 on a Windows 11 host with Docker Desktop, against the local Compose stack and the optional remote basemap. The default dashboard build is offline; the map, event feed, detail panel, and API-key flow are all real data from the local API, not mocked UI state.

[Watch the MP4](assets/atlasstream-demo.mp4) · [Captions](assets/atlasstream-demo.vtt)

## Chapters

| Time | Section |
| --- | --- |
| 0:00 | Title and delivery contract |
| 0:06 | REST ingest and the write path |
| 0:09 | PostgreSQL, JetStream, and the outbox reconciler |
| 0:19 | Bounded worker pool and spatial enrichment |
| 0:29 | Retries, dead letters, and the dashboard |
| 0:42 | Event detail, impact radius, and affected areas |
| 0:49 | API keys, tenants, and quotas |
| 0:54 | Separate API and worker roles |
| 1:00 | Metrics, readiness, and measured load results |
| 1:05 | Tests, backups, migration rollback, and failure lab |
| 1:17 | Repository and license |

## Transcript

Here's AtlasStream — a real-time geospatial pipeline built to be operated, not just demoed.

Events arrive through a tenant-scoped REST API. AtlasStream writes each event to PostgreSQL first, then publishes it to NATS JetStream. If the broker hiccups, the event is already durable, and a reconciler republishes it.

Workers pull from a durable consumer, claim the event in Postgres, and enrich it against neighborhood and asset geometry. They acknowledge only after the result is committed. Failures get delayed retries; exhausted attempts land in a dead-letter stream.

This dashboard uses the same public API as any client. I'll expand a cluster, narrow the feed to road closures, and open an event. The detail view shows the processing timeline, impact radius, affected areas, and nearby infrastructure.

Authentication is key-based, with hashed credentials and per-key rate and daily quotas. API and worker roles scale independently; the Compose override runs two of each behind Caddy.

Metrics, traces, readiness, and dead-letter counts show what the pipeline is doing. The repository also includes integration tests against PostGIS and JetStream, backup and migration rollback procedures, a failure lab, and measured load results with limits stated honestly.

AtlasStream is Apache-2.0. Code, docs, and benchmarks are in the repository.