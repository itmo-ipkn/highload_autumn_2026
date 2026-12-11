#!/usr/bin/env bash
# Part 3 - Redis: fixed-window rate limiter under load + durability across a restart.
#
# Run:  bash scripts/part3.sh > screenshots/raw/part3.txt
# Three screenshot blocks: (1) settings, (2) the limiter under load, (3) durability.
set -uo pipefail
cd "$(dirname "$0")/.."

# load.py talks RESP over a plain socket and uses only the standard library, so the
# same script runs identically inside the redis-load container and on the host against
# the published port 6379. The container is behind the `load` profile (it needs the
# python image, which could not be pulled on the machine these screenshots were taken
# on), so the script prefers the container when the image is present.
if docker image inspect python:3.12-slim > /dev/null 2>&1; then
  LOADER="docker compose run --rm redis-load python /opt/load.py"
  URL="redis://redis:6379/0"
else
  LOADER="python redis/load.py"
  URL="redis://127.0.0.1:6379/0"
fi

r() {
  echo "\$ docker compose exec -T redis sh -c \"redis-cli $1\""
  docker compose exec -T redis sh -c "redis-cli $1"
  echo
}

echo "### SCREENSHOT 1 - persistence and memory settings, read back from the running server"
echo
echo "Config file the container was started with (redis.conf):"
grep -vE '^\s*(#|$)' redis/redis.conf | sed 's/^/    /'
echo
r "CONFIG GET appendonly"
r "CONFIG GET appendfsync"
r "CONFIG GET maxmemory"
r "CONFIG GET maxmemory-policy"
echo
echo "\$ docker compose exec -T redis sh -c \"redis-cli INFO persistence\""
docker compose exec -T redis sh -c "redis-cli INFO persistence"
echo

echo "### SCREENSHOT 2 - the scenario under load"
echo
win=$(( $(date +%s) / 60 ))
echo "Single client, one window, limit 20 requests per 60 s window:"
docker compose exec -T redis sh -c "redis-cli DEL ratelimit:42:$win" > /dev/null
echo "  for i in 1..24; do c=\$(redis-cli INCR ratelimit:42:$win); redis-cli EXPIRE ratelimit:42:$win 60; \
[ \$c -le 20 ] && echo ALLOWED || echo DENIED; done"
for i in $(seq 1 24); do
  c=$(docker compose exec -T redis sh -c "redis-cli INCR ratelimit:42:$win")
  docker compose exec -T redis sh -c "redis-cli EXPIRE ratelimit:42:$win 60" > /dev/null
  if [ "$c" -le 20 ]; then
    echo "  request $i: counter=$c -> ALLOWED"
  else
    echo "  request $i: counter=$c -> DENIED (limit 20 per window)"
  fi
done
echo
echo "\$ docker compose exec -T redis sh -c \"redis-cli FLUSHALL\"   # start from an empty database"
docker compose exec -T redis sh -c "redis-cli FLUSHALL"
echo
echo "\$ $LOADER --mode load --ops 12000 --clients 200 --window 60 --limit 20"
$LOADER --url "$URL" --mode load --ops 12000 --clients 200 --window 60 --limit 20 \
  | tee screenshots/raw/load_before.txt
echo
echo "Keys with no TTL (the checkpoint) are protected by volatile-lru, so they were not evicted:"
r "TTL hw3:snapshot:0"
r "GET hw3:snapshot:0"

echo
echo "### SCREENSHOT 3 - the data survives a restart (AOF replay)"
echo
echo "\$ docker compose exec -T redis sh -c \"redis-cli DBSIZE\""
docker compose exec -T redis sh -c "redis-cli DBSIZE"
echo
echo "\$ docker compose restart redis     # SIGTERM, then start; AOF is replayed on startup"
docker compose restart redis 2>&1
for i in $(seq 1 30); do
  if docker compose exec -T redis sh -c "redis-cli ping" > /dev/null 2>&1; then
    break
  fi
  sleep 2
done
echo
digest=$(grep -oE '[0-9a-f]{64}' screenshots/raw/load_before.txt | head -1)
echo "\$ python redis/load.py --mode verify --expected $digest"
$LOADER --url "$URL" --mode verify --expected "$digest" | tee screenshots/raw/load_after.txt
echo
echo "\$ docker compose exec -T redis sh -c \"redis-cli INFO persistence\""
docker compose exec -T redis sh -c "redis-cli INFO persistence"
