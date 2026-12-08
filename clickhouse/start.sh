#!/bin/bash
set -euo pipefail

export CLICKHOUSE_PASSWORD="${CLICKHOUSE_PASSWORD:-clickhouse_lab_pass}"
analyst_password="${ANALYST_PASSWORD:-analyst_ro_pass}"

hash=$(printf '%s' "$analyst_password" | sha256sum | cut -d' ' -f1)
sed "s/__ANALYST_HASH__/$hash/" \
    /docker-entrypoint-initdb.d/02_users.sql.tpl \
    > /docker-entrypoint-initdb.d/02_users.sql

exec /entrypoint.sh "$@"