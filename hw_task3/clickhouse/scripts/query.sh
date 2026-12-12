#!/usr/bin/env bash
# Run a query file as the read-only analyst. Run from clickhouse/.
#   bash scripts/query.sh queries/q2_top_buyers.sql [extra clickhouse-client args]
set -euo pipefail
f=$1; shift
docker compose exec -T clickhouse clickhouse-client -u analyst_ro --password analyst_pass_2026 \
  --format PrettyCompactMonoBlock --time --queries-file "/queries/$(basename "$f")" "$@" 2>&1 \
  | sed 's/^\([0-9.]*\)$/elapsed: \1 s/' 2>/dev/null  # quiet when the output is cut by head
