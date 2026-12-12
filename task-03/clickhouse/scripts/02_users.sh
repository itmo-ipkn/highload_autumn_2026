#!/bin/bash
set -euo pipefail

: "${ANALYST_RO_PASSWORD:?ANALYST_RO_PASSWORD is not set}"

clickhouse-client --multiline <<SQL
CREATE SETTINGS PROFILE IF NOT EXISTS analyst_ro_profile
    SETTINGS
        readonly = 1,
        max_memory_usage = 2000000000,
        max_execution_time = 30;

CREATE USER IF NOT EXISTS analyst_ro
    IDENTIFIED WITH sha256_password BY '${ANALYST_RO_PASSWORD}'
    SETTINGS PROFILE analyst_ro_profile;

GRANT SELECT ON analytics.* TO analyst_ro;

CREATE QUOTA IF NOT EXISTS analyst_ro_quota
    KEYED BY user_name
    FOR INTERVAL 1 hour MAX queries = 100
    TO analyst_ro;
SQL