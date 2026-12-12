#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

for attempt in $(seq 1 180); do
  if docker compose exec -T --user hadoop client test -f /data/manifest.json 2>/dev/null \
      && docker compose exec -T clickhouse bash -c 'test "$(clickhouse-client --password "$CLICKHOUSE_PASSWORD" --query "SELECT count() FROM homework.events")" = 10000000' 2>/dev/null \
      && docker compose exec -T redis redis-cli ping 2>/dev/null | grep -q '^PONG'; then
    echo 'HDFS dataset, ClickHouse 10000000 rows and Redis are ready.'
    exit 0
  fi

  sleep 2
done

docker compose ps -a
echo 'Initialization did not complete; inspect docker compose logs.' >&2
exit 1
