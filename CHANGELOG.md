# Changelog

All notable changes to AtlasStream are documented here. The format follows Keep a Changelog, and releases use semantic versioning.

## v0.2.0 - 2026-12-05

### Added

- API-key authentication with SHA-256 hashed keys, tenant-bound principals, per-key token buckets, and optional daily ingest quotas.
- `ATLAS_ROLE=api|worker|all`, worker-only health/metrics, and Compose/Kubernetes manifests for independent API and worker replicas.
- Active-active Compose override with a Caddy edge, two API replicas, two workers, and Kubernetes HPA/PDB/ingress/backup resources.
- Optional direct TLS with TLS 1.2+, HSTS, and trusted forwarded-proto handling; CORS now allows the auth and request-ID headers.
- Retention jobs for terminal events and dead letters, PostgreSQL advisory-lock leadership for reconciliation and retention, and explicit down migrations.
- Backup/restore scripts, a Compose `ops` backup profile, and a Kubernetes backup CronJob.
- National Weather Service active-alert connector with deterministic IDs and tenant-scoped ingestion.
- `geo-import` for transactional, validated WGS84 neighborhood and asset catalogs, so enrichment is no longer tied to the Seattle demo fixtures.
- Tenant, per-key quota, worker-routing, migration forward/rollback, custom-geography, retention, advisory-lock, and concurrent stream-creation tests; CI now races the full integration suite and validates Compose and Kubernetes.
- GHCR release workflow with multi-architecture images, SBOM, provenance, and generated release notes.
- `-api-key` support in the load generator and documented 400/600/800/1,000 rps probes, failover exercises, and refreshed microbenchmarks.
- An 87-second walkthrough with captions, transcript, and a poster in the README; the recording uses the optional remote basemap while the default build stays offline.

### Changed

- Ingest/query APIs now require a key when `ATLAS_AUTH_MODE=api_key`; production API roles reject `none` unless `ATLAS_ALLOW_INSECURE_API=true` is explicit.
- Workers no longer require or mount API key material.
- Queries, lists, summaries, and quotas are tenant-scoped; cross-tenant reads return `404` and known foreign UUID reuse returns `409 id_conflict`.
- Daily event quotas are attributed to the API key that admitted each event, not to the tenant as a whole (migration `0003_key_quota`).
- The dashboard prompts for an API key and now defaults to a fully offline basemap; the remote Esri style is opt-in.
- Documentation now distinguishes at-least-once delivery with idempotent effects from exactly-once delivery.

### Fixed

- Concurrent broker startup no longer fails when multiple API replicas race to create the same JetStream stream.
- Compose backup failures now propagate instead of silently producing an empty backup.
- Makefile integration targets, shell escaping, and duplicate phony declarations.
- The HTTP listener is bound before the startup log, so an occupied port exits non-zero instead of reporting a false start.
- Auth key files now reject trailing JSON after the key object.

## v0.1.0 - 2026-12-05

Initial release: durable ingest, bounded workers, retries, dead letters, spatial enrichment, REST API, MapLibre dashboard, compose stack, failure lab, tests, and benchmarks.
