#!/usr/bin/env sh
set -eu

# Dump PostgreSQL in custom format and prune old dumps. Requires pg_dump on
# PATH. For scheduled use, prefer the Compose backup service or the Kubernetes
# CronJob, which run the matching client image.
: "${ATLAS_DATABASE_URL:?set ATLAS_DATABASE_URL}"
OUT_DIR="${1:-backups}"
RETENTION_DAYS="${BACKUP_RETENTION_DAYS:-7}"
mkdir -p "$OUT_DIR"
stamp="$(date -u +%Y%m%dT%H%M%SZ)"
dump="$OUT_DIR/atlasstream-$stamp.dump"
pg_dump "$ATLAS_DATABASE_URL" --format=custom --file="$dump"
find "$OUT_DIR" -type f -name '*.dump' -mtime +"$RETENTION_DAYS" -delete
printf '%s\n' "$dump"
