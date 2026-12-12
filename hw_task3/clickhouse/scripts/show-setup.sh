#!/usr/bin/env bash
# Table contents, partitions and the analyst_ro restrictions. Run from clickhouse/.
set -uo pipefail
adm() { docker compose exec -T clickhouse clickhouse-client --password "${CLICKHOUSE_DEFAULT_PASSWORD:-default_pass_2026}" --format PrettyCompactMonoBlock "$@"; }
ro()  {  # print the result, or "Code: N (ERROR_NAME)" for an error
  local out; out=$(docker compose exec -T clickhouse clickhouse-client -u analyst_ro --password analyst_pass_2026 "$@" 2>&1)
  if grep -q 'Code: ' <<<"$out"; then
    echo "denied -> $(grep -oE 'Code: [0-9]+' <<<"$out" | head -1) $(grep -oE '\([A-Z_]+\)' <<<"$out" | tail -1)"
  else echo "$out" | head -1; fi
}

echo "### events: rows and partitions"
adm -q "SELECT partition, sum(rows) AS rows, min(min_time) AS from, max(max_time) AS to,
               formatReadableSize(sum(data_compressed_bytes)) AS compressed,
               formatReadableSize(sum(data_uncompressed_bytes)) AS uncompressed
        FROM system.parts WHERE table = 'events' AND active
        GROUP BY partition WITH TOTALS ORDER BY partition"
echo "### event types (weights from rand())"
adm -q "SELECT event_type, count() AS events, round(100 * events / sum(events) OVER (), 1) AS pct,
               min(amount) AS min_amount, max(amount) AS max_amount
        FROM events GROUP BY event_type ORDER BY events DESC"
echo "### analyst_ro: profile, quota"
adm -q "SELECT profile_name, setting_name, value FROM system.settings_profile_elements
        WHERE profile_name = 'analyst_ro_profile'"
adm -q "SELECT quota_name, duration, max_queries FROM system.quota_limits WHERE quota_name = 'analyst_ro_quota'"
adm -q "SELECT name, auth_type FROM system.users WHERE name IN ('default', 'analyst_ro')"
echo "### checks"
echo "  analyst_ro SELECT count() : $(ro -q 'SELECT count() FROM events')"
echo "  analyst_ro INSERT         : $(ro -q "INSERT INTO events VALUES (now(), 'view', 1, 'RU', 0)")"
echo "  analyst_ro SET readonly=0 : $(ro -q 'SET readonly = 0')"
echo "  default without password  : denied -> $(curl -s 'http://localhost:8123/?query=SELECT%201' | grep -oE 'Code: [0-9]+|\(REQUIRED_PASSWORD\)' | head -2 | tr '\n' ' ')"
echo "  analyst_ro quota usage    : $(ro -q "SELECT concat(toString(queries), ' / ', toString(max_queries), ' queries this hour') FROM system.quota_usage")"
