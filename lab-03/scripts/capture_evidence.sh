#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

COMPOSE_FILE=docker-compose.part1.yml
compose() { docker compose -f "$COMPOSE_FILE" "$@"; }

out=$(compose exec -T namenode hdfs fsck /data/events.csv -files -blocks -locations)

printf '%s\n' "$out" | grep -E 'bytes, replicated'

printf '%s\n' "$out" | grep -E '^[0-9]+\. .*blk_[0-9]+_[0-9]+ '
