#!/bin/sh
set -eu
cd "$(dirname "$0")"

hdfs() { docker compose exec -T namenode hdfs "$@"; }
redis() { docker compose exec -T redis redis-cli "$@"; }
analyst() {
    docker compose exec -T clickhouse clickhouse-client --user analyst_ro \
        --password ddia_demo_analyst "$@"
}

case "${1:-}" in
    hdfs-health)
        hdfs fsck /input/events.csv -files -blocks -locations
        ;;
    mapreduce)
        mode=${2:-}
        case "$mode" in with|without) ;; *) echo 'Use mapreduce with|without' >&2; exit 2 ;; esac
        docker compose exec -T namenode bash /lab/job.sh "$mode"
        ;;
    hourly|top|quantiles)
        analyst --format PrettyCompact --queries-file "/queries/$1.sql"
        ;;
    redis-load)
        # Pipeline 20,000 updates to 1,000 members. Each member's last score wins.
        awk 'BEGIN {
            for (i = 1; i <= 20000; i++) {
                member = sprintf("player-%04d", (i-1) % 1000 + 1)
                printf "*4\r\n$4\r\nZADD\r\n$6\r\nscores\r\n$%d\r\n%d\r\n$%d\r\n%s\r\n", \
                    length(i), i, length(member), member
            }
        }' | redis --pipe
        printf 'Leaderboard members: '
        redis ZCARD scores
        ;;
    redis-top)
        redis --no-raw ZREVRANGE scores 0 9 WITHSCORES
        ;;
    redis-config)
        redis --no-raw CONFIG GET appendonly appendfsync maxmemory maxmemory-policy
        redis INFO persistence | tr -d '\r' | awk '/^(aof_enabled|aof_current_size|aof_last_write_status):/'
        ;;
    *)
        echo "Usage: $0 hdfs-health | mapreduce with|without | hourly | top | quantiles | redis-load | redis-top | redis-config" >&2
        exit 2
        ;;
esac
