#!/bin/bash
(
    set -euo pipefail
    ch=(clickhouse-client --user default --password "$CLICKHOUSE_PASSWORD")
    rows=$("${ch[@]}" --query 'SELECT count() FROM netinventory.events')
    if [[ $rows != 10000000 ]]; then
        "${ch[@]}" --multiquery <<'SQL'
DROP TABLE IF EXISTS netinventory.events_seed SYNC;
CREATE TABLE netinventory.events_seed AS netinventory.events;
SQL
        "${ch[@]}" --queries-file /lab/clickhouse/seed.sql
        "${ch[@]}" --query 'SELECT throwIf(count() != 10000000) FROM netinventory.events_seed'
        "${ch[@]}" --query 'EXCHANGE TABLES netinventory.events AND netinventory.events_seed'
    fi
    "${ch[@]}" --query 'DROP TABLE IF EXISTS netinventory.events_seed SYNC'
)
