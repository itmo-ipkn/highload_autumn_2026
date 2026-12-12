#!/bin/sh
set -eu
key="bank:daily_turnover:$(date -u +%F):test:$(cat /proc/sys/kernel/random/uuid)"
for batch in 1 2 3; do
    echo "Batch $batch | 5000 payments | ZADD INCR | redis-cli --pipe"
    echo "$key"
    result=$(awk -v b="$batch" -v k="$key" 'BEGIN {
        for (i=1; i<=5000; i++) {
            cents = 100 + (i*(7919+b*2713)+b*12347)%1000000
            printf "ZADD %s INCR %d client_%d\r\n", k, cents, i
        }
    }' | redis-cli --pipe)
    echo "$result"
    echo "$result" | grep -q '^errors: 0, replies: 5000$'
    count=$(redis-cli ZCARD "$key")
    test "$count" = 5000
    echo "ZCARD = $count | payments so far = $((batch*5000))"
    echo "ZREVRANGE 0 9 WITHSCORES | cumulative turnover (RUB)"
    redis-cli --raw ZREVRANGE "$key" 0 9 WITHSCORES | paste - - |
        awk '{printf "%2d. %-14s %12.2f RUB\n", NR, $1, $2/100} END {if (NR!=10) exit 1}'
    redis-cli INFO persistence | grep '^aof_enabled'
    redis-cli INFO memory | grep -E '^(used_memory_human|maxmemory_human|maxmemory_policy):'
    if [ "${1:-}" = "--step" ] && [ "$batch" -lt 3 ]; then
        printf 'Press Enter for next batch... '
        read -r answer
    fi
done
