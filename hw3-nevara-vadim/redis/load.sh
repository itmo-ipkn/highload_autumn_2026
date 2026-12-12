#!/bin/sh
set -eu

clients=8
requests=1000
limit=100
window=60
case "${1:-}" in
    many)  keys=40 ;;
    hot)   keys=1 ;;
    reset) keys=1; window=5 ;;
    *) echo "Usage: sh load.sh many|hot|reset" >&2; exit 2 ;;
esac

redis() {
    redis-cli -h redis --raw -e "$@"
}

now_ms() {
    redis TIME | awk 'NR == 1 { sec = $1 } NR == 2 { printf "%.0f", sec * 1000 + $1 / 1000 }'
}

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
# A new prefix isolates repeated or simultaneous runs without clearing the database.
prefix="hw3:${work##*/}"
sha=$(redis -x SCRIPT LOAD < limit.lua)
awk -v sha="$sha" -v prefix="$prefix" -v keys="$keys" -v requests="$requests" \
    -v limit="$limit" -v window="$window" 'BEGIN {
        for (i = 0; i < requests; i++)
            print "EVALSHA", sha, 1, prefix ":" (i % keys), limit, window
    }' > "$work/commands"

run_wave() {
    start=$(now_ms)
    pids=""
    for client in $(seq 1 "$clients"); do
        redis < "$work/commands" > "$work/$client.out" &
        pids="$pids $!"
    done
    for pid in $pids; do
        wait "$pid"
    done
    finish=$(now_ms)
    elapsed=$((finish - start))
    if [ "$elapsed" -le 0 ]; then
        echo "Cannot measure elapsed time from Redis TIME" >&2
        exit 1
    fi

    # Each client visits the keys in the same round-robin order.
    awk -v keys="$keys" -v limit="$limit" -v total="$((clients * requests))" \
        -v ms="$elapsed" '
        $0 !~ /^[01]$/ { print "Unexpected Redis reply:", $0; exit 1 }
        { allowed[(FNR - 1) % keys] += $1; accepted += $1 }
        END {
            if (NR != total) {
                print "Expected", total, "replies, got", NR
                exit 1
            }
            for (key = 0; key < keys; key++) {
                if (allowed[key] != limit) {
                    print "Key", key, "accepted", allowed[key], "instead of", limit
                    exit 1
                }
            }
            printf "Allowed %d | Rejected %d | %d ms | %.0f requests/s\n",
                   accepted, NR - accepted, ms, NR * 1000 / ms
            printf "Keys verified: %d | Exactly %d allowed per key\n", keys, limit
        }' "$work"/*.out

    count=$(redis GET "$prefix:0")
    ttl=$(redis PTTL "$prefix:0")
    echo "Key 0: counter=$count, remaining TTL=$ttl ms"
    [ "$count" = "$((clients * requests / keys))" ] && [ "$ttl" -gt 0 ] || exit 1
}

echo "Redis fixed window | $1 | keys=$keys | limit=$limit per ${window}s"
echo "$clients concurrent clients x $requests calls = $((clients * requests)) requests per wave"
run_wave
if [ "$1" = reset ]; then
    sleep "$window"
    exists=$(redis EXISTS "$prefix:0")
    echo "After ${window}s: EXISTS=$exists (expected 0)"
    [ "$exists" = 0 ] || exit 1
    echo "Second wave on the same key"
    run_wave
fi
