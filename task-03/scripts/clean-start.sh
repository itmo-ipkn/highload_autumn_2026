#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

project=ddia-hw3-clean

if [ -n "$(docker ps -aq --filter "label=com.docker.compose.project=$project")" ] \
    || [ -n "$(docker volume ls -q --filter "label=com.docker.compose.project=$project")" ]; then
  echo "Project $project already exists; refusing to reuse or remove it" >&2
  exit 1
fi

restore() {
  docker compose -p "$project" down -v
  docker compose up -d
}

trap restore EXIT
docker compose stop
docker compose -p "$project" up -d

ready=0

for attempt in $(seq 1 180); do
  if docker compose -p "$project" exec -T --user hadoop client test -f /data/manifest.json 2>/dev/null \
      && docker compose -p "$project" exec -T clickhouse bash -c 'test "$(clickhouse-client --password "$CLICKHOUSE_PASSWORD" --query "SELECT count() FROM homework.events")" = 10000000' 2>/dev/null; then
    ready=1
    break
  fi

  sleep 2
done

if [ "$ready" != 1 ]; then
  docker compose -p "$project" logs --tail 40
  exit 1
fi

docker compose -p "$project" exec -T --user hadoop client \
  hdfs fsck /events/events.csv -files -blocks -locations
docker compose -p "$project" exec -T --user hadoop client yarn node -list
docker compose -p "$project" exec -T redis redis-cli ping
docker compose -p "$project" up -d

rows=$(docker compose -p "$project" exec -T clickhouse bash -c 'clickhouse-client --password "$CLICKHOUSE_PASSWORD" --query "SELECT count() FROM homework.events"')

if [ "$rows" != 10000000 ]; then
  echo "Repeated startup changed ClickHouse row count: $rows" >&2
  exit 1
fi

echo 'CLEAN_START_PASS: empty volumes initialized without manual commands; repeated startup kept 10000000 rows.'
