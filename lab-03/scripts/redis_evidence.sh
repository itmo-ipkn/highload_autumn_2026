#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

COMPOSE_FILE=docker-compose.part3.yml
compose() { docker compose -f "$COMPOSE_FILE" "$@"; }

echo "4. Load test + eviction demo (P3-2, P3-4)"
uv run python src/lab03/ratelimit.py --requests 6000 --clients 200 --flush --evict-demo 40000

echo "5. AOF persistence check (P3-1)"
compose exec -T redis redis-cli SET p3:persistence "aof-survives-restart" EX 3600
compose restart redis
for _ in $(seq 1 30); do
  value=$(compose exec -T redis redis-cli GET p3:persistence || true)
  [ "$value" = "aof-survives-restart" ] && break
  sleep 2
done
echo "value after restart: $value"
