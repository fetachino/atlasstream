#!/usr/bin/env bash
# Thin wrapper around cmd/loadgen. Extra arguments are forwarded.
set -euo pipefail
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"

url="${ATLAS_API_URL:-http://localhost:8080}"
rate="${LOAD_RATE:-50}"
duration="${LOAD_DURATION:-30s}"
concurrency="${LOAD_CONCURRENCY:-16}"

exec go run ./cmd/loadgen \
  -url "$url" \
  -rate "$rate" \
  -duration "$duration" \
  -concurrency "$concurrency" \
  "$@"
