#!/bin/sh
set -eu
hash=$(printf %s "$CLICKHOUSE_ANALYST_PASSWORD" | sha256sum)
exec clickhouse-client --password "$CLICKHOUSE_PASSWORD" --param_analyst_hash="${hash%% *}" --multiquery < /docker-entrypoint-initdb.d/templates/02_users.sql
