#!/usr/bin/env bash
# Part 2 demo transcript, in README order. Each "SCREENSHOT n" block is one PNG.
# Run: bash scripts/part2.sh > screenshots/raw/part2.txt 2>&1
set -uo pipefail
cd "$(dirname "$0")/.."

PW_DEFAULT="hw3_default_2026"
PW_ANALYST="hw3_analyst_ro_2026"

CH() { docker compose exec -T clickhouse clickhouse-client "$@"; }
Q() { CH -u "$1" --password "$2" --database hw3 --query "$3"; }

# The quota is aligned to clock hours, so the demo runs in a fresh window;
# otherwise the "101st query" would already be denied before we start.
echo "### SCREENSHOT 1 - table engine, partition key, sort key, three partitions"
echo

# The quota is aligned to clock hours, so the demo runs in a fresh window;
# otherwise the "101st query" in screenshot 3 would already be denied before we start.
used=$(CH -u default --password "$PW_DEFAULT" --query "SELECT queries FROM system.quotas_usage WHERE quota_name = 'analyst_ro_hourly'")
echo "Quota usage in the current clock-hour window: $used"
if [ "$used" != "0" ]; then
  echo "Waiting for the next clock-hour window to start..."
  for i in $(seq 1 90); do
    used=$(CH -u default --password "$PW_DEFAULT" --query "SELECT queries FROM system.quotas_usage WHERE quota_name = 'analyst_ro_hourly'")
    [ "$used" = "0" ] && break
    sleep 60
  done
fi
echo "Fresh window: $used queries used."
echo
show() { echo "\$ docker compose exec -T clickhouse clickhouse-client $1"; }
show '-u default --password "hw3_default_2026" --database hw3 --query "SELECT version()"'
CH -u default --password "$PW_DEFAULT" --database hw3 --query "SELECT version()"
echo
show '-u default --password "hw3_default_2026" --database hw3 --query "SHOW CREATE TABLE events"'
CH -u default --password "$PW_DEFAULT" --database hw3 --query "SHOW CREATE TABLE events"
echo
show '-u default --password "hw3_default_2026" --database hw3 --query "SELECT count() AS row_count FROM events"'
CH -u default --password "$PW_DEFAULT" --database hw3 --query "SELECT count() AS row_count FROM events"
echo
show '-u default --password "hw3_default_2026" --database hw3 --query "SELECT partition, count(*) AS parts, sum(rows) AS rows_in_partition, sum(bytes_on_disk) AS bytes_on_disk FROM system.parts WHERE database = '"'"'hw3'"'"' AND table = '"'"'events'"'"' AND active GROUP BY partition ORDER BY partition FORMAT PrettyCompactMonoBlock"'
CH -u default --password "$PW_DEFAULT" --database hw3 --query "SELECT partition, count(*) AS parts, sum(rows) AS rows_in_partition, sum(bytes_on_disk) AS bytes_on_disk FROM system.parts WHERE database = 'hw3' AND table = 'events' AND active GROUP BY partition ORDER BY partition FORMAT PrettyCompactMonoBlock"
echo
show '-u default --password "hw3_default_2026" --database hw3 --query "SELECT event_type, count() AS rows, round(count()/100000, 2) AS percent, countIf(amount = 0) AS rows_with_zero_amount FROM events GROUP BY event_type ORDER BY rows DESC FORMAT PrettyCompactMonoBlock"'
CH -u default --password "$PW_DEFAULT" --database hw3 --query "SELECT event_type, count() AS rows, round(count()/100000, 2) AS percent, countIf(amount = 0) AS rows_with_zero_amount FROM events GROUP BY event_type ORDER BY rows DESC FORMAT PrettyCompactMonoBlock"
echo
show '-u default --password "hw3_default_2026" --database hw3 --query "SELECT country, count() AS rows, round(count()/100000, 2) AS percent FROM events GROUP BY country ORDER BY rows DESC FORMAT PrettyCompactMonoBlock"'
CH -u default --password "$PW_DEFAULT" --database hw3 --query "SELECT country, count() AS rows, round(count()/100000, 2) AS percent FROM events GROUP BY country ORDER BY rows DESC FORMAT PrettyCompactMonoBlock"
echo
show '-u default --password "hw3_default_2026" --database hw3 --query "SELECT toStartOfHour(event_time) AS hour, count() AS rows FROM events WHERE event_time >= '"'"'2026-11-15'"'"' AND event_time < '"'"'2026-11-16'"'"' GROUP BY hour ORDER BY hour FORMAT PrettyCompactMonoBlock"'
CH -u default --password "$PW_DEFAULT" --database hw3 --query "SELECT toStartOfHour(event_time) AS hour, count() AS rows FROM events WHERE event_time >= '2026-11-15' AND event_time < '2026-11-16' GROUP BY hour ORDER BY hour FORMAT PrettyCompactMonoBlock"
echo
show '-u default --password "hw3_default_2026" --database hw3 --query "SELECT min(event_time) AS first_row, max(event_time) AS last_row, min(user_id) AS min_user_id, max(user_id) AS max_user_id FROM events"'
CH -u default --password "$PW_DEFAULT" --database hw3 --query "SELECT min(event_time) AS first_row, max(event_time) AS last_row, min(user_id) AS min_user_id, max(user_id) AS max_user_id FROM events"

echo
echo "### SCREENSHOT 2 - three analytical queries as analyst_ro"
echo
echo 'Query 1: events per hour per event type.'
Q analyst_ro "$PW_ANALYST" "SELECT toStartOfHour(event_time) AS hour, event_type, count() AS events FROM events WHERE event_time >= '2026-11-15' AND event_time < '2026-11-16' GROUP BY hour, event_type ORDER BY hour, events DESC FORMAT PrettyCompactMonoBlock"
echo
echo 'Query 2: top 10 users by total purchase amount.'
Q analyst_ro "$PW_ANALYST" "SELECT user_id, count() AS purchases, round(sum(amount), 2) AS total_amount FROM events WHERE event_type = 'purchase' GROUP BY user_id ORDER BY total_amount DESC LIMIT 10 FORMAT PrettyCompactMonoBlock"
echo
echo 'Query 3: amount quantiles (p50 / p90 / p99) per country.'
Q analyst_ro "$PW_ANALYST" "SELECT country, count() AS rows, quantiles(0.5, 0.9, 0.99)(amount) AS p50_p90_p99 FROM events GROUP BY country ORDER BY rows DESC FORMAT PrettyCompactMonoBlock"

echo
echo "### SCREENSHOT 3 - analyst_ro user, its settings, quota, grants, quota denial"
echo
show '-u default --password "hw3_default_2026" --query "SELECT name, storage, auth_type FROM system.users FORMAT PrettyCompactMonoBlock"'
CH -u default --password "$PW_DEFAULT" --query "SELECT name, storage, auth_type FROM system.users FORMAT PrettyCompactMonoBlock"
echo
show '-u default --password "hw3_default_2026" --query "SHOW CREATE USER analyst_ro"'
CH -u default --password "$PW_DEFAULT" --query "SHOW CREATE USER analyst_ro"
echo
show '-u default --password "hw3_default_2026" --query "SHOW CREATE QUOTA analyst_ro_hourly"'
CH -u default --password "$PW_DEFAULT" --query "SHOW CREATE QUOTA analyst_ro_hourly"
echo
show '-u analyst_ro --password "hw3_analyst_ro_2026" --query "SHOW GRANTS FOR analyst_ro"'
Q analyst_ro "$PW_ANALYST" "SHOW GRANTS FOR analyst_ro"
echo
echo 'Filling the quota up to its limit (the analytical queries above already used some queries):'
used=$(CH -u default --password "$PW_DEFAULT" --query "SELECT queries FROM system.quotas_usage WHERE quota_name = 'analyst_ro_hourly'")
for i in $(seq $((used + 1)) 100); do
  Q analyst_ro "$PW_ANALYST" "SELECT count() FROM events" > /dev/null
done
show '-u default --password "hw3_default_2026" --query "SELECT quota_name, start_time, queries, max_queries FROM system.quotas_usage WHERE quota_name = '"'"'analyst_ro_hourly'"'"' FORMAT PrettyCompactMonoBlock"'
CH -u default --password "$PW_DEFAULT" --query "SELECT quota_name, start_time, queries, max_queries FROM system.quotas_usage WHERE quota_name = 'analyst_ro_hourly' FORMAT PrettyCompactMonoBlock"
echo
echo 'The 101st query as analyst_ro:'
Q analyst_ro "$PW_ANALYST" "SELECT count() FROM events"
echo "exit code: $?"
echo
echo 'The quota is per user, so default is not affected:'
Q default "$PW_DEFAULT" "SELECT count() FROM events"
echo
echo 'The default user also has a password (set by the entrypoint on first start).'
echo 'Inside the container the client picks the password up from the CLICKHOUSE_PASSWORD'
echo 'environment variable, so the env is cleared to prove the password is really required:'
echo '$ docker compose exec -T clickhouse env -u CLICKHOUSE_PASSWORD clickhouse-client -u default --database hw3 --query "SELECT 1"'
docker compose exec -T clickhouse env -u CLICKHOUSE_PASSWORD clickhouse-client -u default --database hw3 --query "SELECT 1" 2>&1 | head -4
