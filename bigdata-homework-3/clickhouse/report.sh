#!/bin/bash
set -euo pipefail

query=${1:-}
case "$query" in
    hourly|top|quantiles) ;;
    *) echo 'Usage: report.sh hourly|top|quantiles' >&2; exit 2 ;;
esac
client=(clickhouse-client --user analyst_ro --password "$ANALYST_PASSWORD")
if [[ $query == hourly ]]; then
    result=$(mktemp)
    trap 'rm -f "$result"' EXIT
    "${client[@]}" --format TSVWithNames --queries-file /lab/clickhouse/queries/hourly.sql >"$result"
    sed -n '1,16p' "$result"
    printf '\nTotal hourly groups: %d\n' "$(( $(wc -l <"$result") - 1 ))"
else
    "${client[@]}" --format PrettyCompact --queries-file "/lab/clickhouse/queries/$query.sql"
fi
