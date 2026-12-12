#!/usr/bin/env bash
set -euo pipefail

rows=$(clickhouse-client --password "$CLICKHOUSE_PASSWORD" --query 'SELECT count() FROM homework.events')

if [ "$rows" = 10000000 ]; then
  echo 'Seed already present: 10000000 rows'
  exit 0
fi

if [ "$rows" != 0 ]; then
  echo "Unexpected partial seed ($rows rows); refusing to duplicate data" >&2
  exit 1
fi

clickhouse-client --password "$CLICKHOUSE_PASSWORD" --multiquery < /docker-entrypoint-initdb.d/seed-query.txt
