#!/usr/bin/env bash
# Sourced by the ClickHouse image after it starts the initialization server.
analyst_hash=$(printf '%s' "$CLICKHOUSE_ANALYST_PASSWORD" | sha256sum | cut -d ' ' -f 1)
[[ $analyst_hash =~ ^[0-9a-f]{64}$ ]]
sed "s/__ANALYST_HASH__/$analyst_hash/g" /docker-entrypoint-initdb.d/sql/02_users.sql | "${clickhouseclient[@]}"
unset analyst_hash
