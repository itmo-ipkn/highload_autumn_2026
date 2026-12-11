#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 1 || $# -gt 2 ]]; then
    echo 'Usage: clickhouse-experiments.sh COMPOSE_PROJECT [hourly|purchases|quantiles]' >&2
    exit 2
fi

root=$(cd "$(dirname "$0")/.." && pwd)
project=$1
queries="$root/clickhouse/queries"

query() {
    local user=$1
    shift
    "$root/scripts/compose.sh" -p "$project" exec -T clickhouse sh -eu -c '
        user=$1
        shift
        password=$CLICKHOUSE_PASSWORD
        if [ "$user" = analyst_ro ]; then
            password=$CLICKHOUSE_ANALYST_PASSWORD
        fi
        exec clickhouse-client --user "$user" --password "$password" "$@"
    ' clickhouse-query "$user" "$@"
}

show_report() {
    local statement
    statement=$(cat "$queries/$1.sql")
    if [[ $1 == 01_hourly_events ]]; then
        statement+=$'\nLIMIT 12'
    fi
    printf 'ClickHouse | analyst_ro\n\n%s\n\n' "$statement"
    query analyst_ro --format PrettyCompact --query "$statement"
}

case "${2:-}" in
    hourly) show_report 01_hourly_events; exit ;;
    purchases) show_report 02_top_purchases; exit ;;
    quantiles) show_report 03_country_quantiles; exit ;;
    '') ;;
    *) echo "Unknown report: $2" >&2; exit 2 ;;
esac

mkdir -p "$root/logs/clickhouse"
reports=$(mktemp -d "$root/logs/clickhouse/run.XXXXXXXX")
printf 'Reports: %s\n' "$reports"

dataset=$(query default --query "
    SELECT count(), arraySort(groupUniqArray(toYYYYMM(event_time))), min(user_id), max(user_id),
        countIf(event_time < toDateTime('2026-09-01 00:00:00', 'UTC')
             OR event_time >= toDateTime('2026-12-01 00:00:00', 'UTC')),
        countIf(event_type IN ('view', 'click') AND amount != 0),
        countIf(event_type NOT IN ('view', 'click') AND amount NOT BETWEEN 1 AND 1000)
    FROM default.events")
if [[ $dataset != $'10000000\t[202609,202610,202611]\t1\t100000\t0\t0\t0' ]]; then
    printf 'Unexpected dataset metadata: %s\n' "$dataset" >&2
    exit 1
fi

access=$(query analyst_ro --query "
    SELECT getSetting('readonly'), getSetting('max_memory_usage'),
        getSetting('max_execution_time'), count() FROM default.events")
quota=$(query default --query "
    SELECT duration, max_queries, apply_to_list
    FROM system.quota_limits AS limits
    INNER JOIN system.quotas AS quotas ON limits.quota_name = quotas.name
    WHERE name = 'events_analyst_hourly'")
auth_type=$(query default --query "SELECT auth_type FROM system.users WHERE name = 'analyst_ro'")
if [[ $access != $'1\t2147483648\t30\t10000000' || $quota != $'3600\t100\t[\'analyst_ro\']' ||
      $auth_type != "['sha256_password']" ]]; then
    printf 'Unexpected analyst settings: %s | %s | %s\n' "$access" "$quota" "$auth_type" >&2
    exit 1
fi

if query analyst_ro --query 'INSERT INTO default.events SELECT * FROM default.events LIMIT 0' \
        > "$reports/write-test.log" 2>&1 ||
        ! awk '/READONLY|ACCESS_DENIED/ { found = 1 } END { exit !found }' "$reports/write-test.log"; then
    printf 'Expected ClickHouse to reject INSERT. See %s/write-test.log\n' "$reports" >&2
    exit 1
fi

{
    query default --format TSVRaw --query 'SHOW CREATE TABLE default.events'
    printf '\nRows: 10000000 | Months: 202609, 202610, 202611 | User IDs: 1–100000\n'
    printf 'Out-of-range timestamps and amounts: 0\n'
    query default --format PrettyCompact --query '
        SELECT event_type, count() AS events, round(count() / 100000, 2) AS share_pct
        FROM default.events GROUP BY event_type ORDER BY events DESC'
    printf '\nanalyst_ro: SELECT succeeded | INSERT rejected | SHA-256 authentication\n'
    query default --format TSVRaw --multiquery --query '
        SHOW GRANTS FOR analyst_ro;
        SHOW CREATE SETTINGS PROFILE events_analyst_limits;
        SHOW CREATE QUOTA events_analyst_hourly;'
} | tee "$reports/setup.txt"

query analyst_ro --format TSVWithNames --query "$(cat "$queries/01_hourly_events.sql")" > "$reports/hourly-events.tsv"
show_report 01_hourly_events | tee "$reports/01-hourly-events.txt"
show_report 02_top_purchases | tee "$reports/02-top-purchases.txt"
show_report 03_country_quantiles | tee "$reports/03-country-quantiles.txt"

query analyst_ro --format TSVRaw --query "EXPLAIN indexes = 1
$(cat "$queries/02_top_purchases.sql")" | tee "$reports/purchase-indexes.txt"
query analyst_ro --format PrettyCompact --query '
    SELECT country, count() AS events, round(100 * countIf(amount = 0) / count(), 2) AS zero_amount_pct
    FROM default.events GROUP BY country ORDER BY country' | tee "$reports/zero-amounts.txt"
