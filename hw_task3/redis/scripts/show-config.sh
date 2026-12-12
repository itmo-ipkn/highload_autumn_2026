#!/usr/bin/env bash
# Redis settings + proof that AOF survives a restart. Run from redis/.
set -euo pipefail
cli() { docker compose exec -T redis redis-cli "$@"; }
echo "### CONFIG GET"
for k in appendonly appendfsync maxmemory maxmemory-policy; do printf "  %-18s %s\n" "$k" "$(cli CONFIG GET $k | tail -1)"; done
echo "### INFO persistence / memory"
cli INFO persistence | grep -E '^(aof_enabled|aof_last_write_status|aof_current_size|aof_rewrites):' | sed 's/^/  /'
cli INFO memory | grep -E '^(used_memory_human|maxmemory_human|maxmemory_policy):' | sed 's/^/  /'
cli INFO stats | grep -E '^(evicted_keys|expired_keys):' | sed 's/^/  /'
echo "### /data/appendonlydir"
docker compose exec -T redis ls -la /data/appendonlydir | tail -n +4 | sed 's/^/  /'
echo "### AOF durability: restart the container"
cli SET demo:aof "written at $(date +%T)" >/dev/null
before_keys=$(cli DBSIZE); before_audit=$(cli HLEN audit:allowed)
docker compose restart redis >/dev/null 2>&1
until [ "$(cli PING 2>/dev/null)" = PONG ]; do sleep 0.5; done  # LOADING while the AOF is replayed
echo "  before restart: DBSIZE=$before_keys  HLEN audit:allowed=$before_audit"
echo "  after  restart: DBSIZE=$(cli DBSIZE)  HLEN audit:allowed=$(cli HLEN audit:allowed)  demo:aof=\"$(cli GET demo:aof)\""
