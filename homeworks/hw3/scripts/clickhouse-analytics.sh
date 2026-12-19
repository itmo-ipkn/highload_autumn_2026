#!/bin/sh
set -eu
here=$(dirname "$0")
out=$(mktemp)
trap 'rm -f "$out"' EXIT
for file in "$here"/../deploy/clickhouse/queries/*.sql; do
  cat "$file"
  "$here/clickhouse-client.sh" analyst_ro --format TSVWithNames < "$file" > "$out"
  awk 'NR <= 13; END {print "(" NR-1 " rows)"}' "$out"
done
