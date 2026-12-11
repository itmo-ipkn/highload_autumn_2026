#!/usr/bin/env bash
# Sourced by the ClickHouse image after schema and access setup.
event_rows=$("${clickhouseclient[@]}" --query 'SELECT count() FROM default.events')
if [[ $event_rows == 0 ]]; then
    "${clickhouseclient[@]}" --queries-file /docker-entrypoint-initdb.d/sql/03_seed.sql
    echo 'Seeded default.events with 10000000 rows'
else
    "${clickhouseclient[@]}" --query 'DROP TABLE IF EXISTS default.events_seed SYNC'
    echo "Reusing default.events with $event_rows rows"
fi
unset event_rows
