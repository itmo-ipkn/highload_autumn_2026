#!/usr/bin/env bash
# 3 replicas of the load generator share the same client names (= same counters in Redis).
# The limit must hold globally: allowed per (client, window) <= LIMIT summed over replicas.
set -euo pipefail
docker compose exec -T redis redis-cli DEL audit:allowed >/dev/null
docker compose up -d --scale loadgen=3 --force-recreate --no-deps loadgen >/dev/null 2>&1
echo "3 loadgen replicas running ($(docker compose ps -a loadgen --format '{{.Name}}' | tr '\n' ' '))..."
while [ "$(docker compose ps loadgen --format '{{.Name}}' | wc -l)" -gt 0 ]; do sleep 2; done
for c in $(docker compose ps -a loadgen --format '{{.Name}}'); do
  echo "### $c"
  docker logs "$c" 2>&1 | sed -n '/==== result/,/^$/p' | grep -E 'checks:|allowed :|rejected:' | sed 's/^/  /'
  docker logs "$c" 2>&1 | grep -E '^(group|normal|bots) ' | sed 's/^/  /'
done
echo
docker compose run --rm -T loadgen verify
