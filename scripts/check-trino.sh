#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
metadata="$PWD/.local/warehouse/payments/gold/metadata"
version=$(cat "$metadata/version-hint.text")
file="$metadata/v$version.metadata.json"
test -f "$file"
docker compose exec -T catalog psql -v ON_ERROR_STOP=1 -U postgres \
  -v metadata="file://$file" < sql/local_catalog.sql
docker compose exec -T trino trino --execute "$(cat sql/check_gold.sql)"
