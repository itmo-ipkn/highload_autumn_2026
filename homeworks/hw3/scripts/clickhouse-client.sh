#!/bin/sh
set -eu
case "${1:-}" in
  analyst_ro|default) user=$1; shift ;;
  *) echo 'usage: clickhouse-client.sh analyst_ro|default [client args]' >&2; exit 2 ;;
esac
exec docker compose exec -T clickhouse sh -c '
  if [ "$1" = analyst_ro ]; then CLICKHOUSE_PASSWORD=$CLICKHOUSE_ANALYST_PASSWORD; fi
  exec clickhouse-client --user "$@"
' sh "$user" "$@"
