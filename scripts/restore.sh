#!/usr/bin/env sh
set -eu

# Destructive restore. Set ATLAS_RESTORE_CONFIRM=restore to acknowledge that
# the target database will be overwritten.
: "${ATLAS_DATABASE_URL:?set ATLAS_DATABASE_URL}"
backup="${1:?usage: restore.sh <backup.dump>}"
if [ "${ATLAS_RESTORE_CONFIRM:-}" != "restore" ]; then
  echo "refusing to overwrite the target without ATLAS_RESTORE_CONFIRM=restore" >&2
  exit 2
fi
test -f "$backup" || { echo "backup not found: $backup" >&2; exit 2; }
pg_restore --clean --if-exists --no-owner --dbname "$ATLAS_DATABASE_URL" "$backup"
echo "restored $backup"
