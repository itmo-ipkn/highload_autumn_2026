#!/bin/sh

set -eu

key=hw3:leaderboard

redis-cli -e DEL "$key" >/dev/null

redis-cli -e CONFIG GET maxmemory maxmemory-policy appendonly

for round in 1 2 3; do

    echo "=== Round $round / 3 ==="

    awk -v round="$round" -v key="$key" 'BEGIN {
        for (i = 0; i < 10000; i++) {
            score = round * 10000 + (7919 * i + 137 * round) % 10000
            printf "ZADD %s %d player:%05d\r\n", key, score, i
        }
    }' | redis-cli -e --pipe --pipe-timeout 15

    size=$(redis-cli -e ZCARD "$key")

    top=$(redis-cli -e --raw ZREVRANGE "$key" 0 0 WITHSCORES | tail -n 1)

    [ "$size" -eq 10000 ] && [ "$top" -eq $((round * 10000 + 9999)) ] || exit 1

    echo "ZADD total=$((round * 10000)) players=$size"

    redis-cli -e --raw ZREVRANGE "$key" 0 4 WITHSCORES | paste - -

    redis-cli -e INFO persistence | grep -E '^aof_(enabled|last_write_status):'

    redis-cli -e INFO memory | grep '^used_memory_human:'

done
