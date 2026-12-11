#!/usr/bin/env bash
# Запускает SQL-запрос из clickhouse/queries по номеру:
#   ./scripts/ch-query.sh 2
set -euo pipefail

number="${1:?использование: ch-query.sh <1|2|3>}"
file=$(ls clickhouse/queries/"${number}"-*.sql 2>/dev/null | head -1)
[ -n "$file" ] || { echo "нет запроса с номером ${number}" >&2; exit 1; }

docker compose exec -T clickhouse clickhouse-client \
    --password "${CLICKHOUSE_PASSWORD:-clickhouse_lab_pass}" \
    --format PrettyCompact \
    --multiquery < "$file"