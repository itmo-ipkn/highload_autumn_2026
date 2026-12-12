#!/bin/bash
set -euo pipefail

echo "Start 02"

ro_hash="$(printf '%s' "${CH_ANALYST_RO_PASSWORD:?CH_ANALYST_RO_PASSWORD is not set - copy .env.example to .env}" | sha256sum | cut -d' ' -f1)"

clickhouse-client --multiquery --host 127.0.0.1 -u default --password "${CLICKHOUSE_PASSWORD}" <<SQL

CREATE USER IF NOT EXISTS analyst_ro
    IDENTIFIED WITH sha256_hash BY '${ro_hash}';

CREATE SETTINGS PROFILE IF NOT EXISTS analyst_ro_profile
    SETTINGS readonly = 1, max_memory_usage = 2000000000, max_execution_time = 30
    TO analyst_ro;

CREATE QUOTA IF NOT EXISTS analyst_ro_hourly
    FOR INTERVAL 1 hour MAX queries = 100
    TO analyst_ro;

GRANT SELECT ON lab03.* TO analyst_ro;
SQL

echo "Done 02: analyst_ro, analyst_ro_profile, analyst_ro_hourly, grant"
