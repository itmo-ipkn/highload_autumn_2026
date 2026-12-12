#!/usr/bin/env bash
# Start a load run in background and watch Redis while it is under load. Run from redis/.
set -euo pipefail
cli() { docker compose exec -T redis redis-cli "$@"; }
docker compose exec -T redis redis-cli CONFIG RESETSTAT >/dev/null
docker compose run --rm -d -e DURATION_SEC=30 loadgen >/dev/null 2>&1
sleep 2
echo "### INFO every second while loadgen is running"
printf "  %-9s %8s %14s %6s %10s %13s %8s\n" time "ops/s" "total cmds" keys "used mem" "expired keys" evicted
for i in $(seq 1 8); do
  info=$(cli INFO all | tr -d '\r')
  g() { sed -n "s/^$1:\(.*\)/\1/p" <<<"$info"; }
  printf "  %-9s %8s %14s %6s %10s %13s %8s\n" "$(date +%T)" "$(g instantaneous_ops_per_sec)" \
    "$(g total_commands_processed)" "$(cli DBSIZE)" "$(g used_memory_human)" "$(g expired_keys)" "$(g evicted_keys)"
  sleep 1
done
echo
echo "### limiter keys of the last complete window: key -> INCR counter (TTL); allowed = min(counter, 20)"
docker compose exec -T redis sh -c '
  w=$(( $(date +%s) - 1 ))   # window id = epoch second (WINDOW_SEC=1), previous window
  for k in rl:bot-01:$w rl:bot-02:$w rl:api-key-01:$w rl:api-key-02:$w rl:api-key-03:$w; do
    printf "  %-26s -> %5s  (ttl %ss)\n" "$k" "$(redis-cli GET $k)" "$(redis-cli TTL $k)"
  done'
echo
echo "### INFO commandstats: one check = MULTI, INCR, EXPIRE NX, EXEC"
cli INFO commandstats | tr -d '\r' | grep -E 'cmdstat_(incr|expire|multi|exec):' | sed 's/,rejected_calls.*//; s/^/  /'
sleep 15
