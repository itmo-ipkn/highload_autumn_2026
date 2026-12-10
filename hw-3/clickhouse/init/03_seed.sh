#!/usr/bin/env bash
set -euo pipefail
count=$(clickhouse-client --password "$CLICKHOUSE_PASSWORD" --query 'SELECT count() FROM hw3.events')
if [[ "$count" != 10000000 ]]; then
    clickhouse-client --password "$CLICKHOUSE_PASSWORD" --multiquery < /opt/lab/seed.sql
fi
