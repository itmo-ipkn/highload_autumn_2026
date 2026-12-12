#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

usage() {
    echo "Использование: $0 hourly [число_строк] | purchases | countries | stats" >&2
    exit 2
}

case "${1:-}" in
    hourly|purchases|countries|stats) ;;
    *) usage ;;
esac

query=$(<"clickhouse/queries/$1.sql")
format=PrettyCompactMonoBlock
if (( $# > 1 )); then
    [[ $# == 2 && $1 == hourly && $2 =~ ^[1-9][0-9]*$ ]] || usage
    query="${query%;} LIMIT $2"
elif [[ $1 == hourly ]]; then
    # Pretty может обрезать длинную таблицу. Вся почасовая выборка доступна в TSV.
    format=TSVWithNames
fi

# Демо-пароль соответствует SHA-256 в init/02_users.sql.
docker compose exec -T -e CLICKHOUSE_PASSWORD=hw3-demo-analyst clickhouse \
    clickhouse-client --user analyst_ro --format "${QUERY_FORMAT:-$format}" --query "$query"
