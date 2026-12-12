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
    *)
        echo "Usage: $0 hdfs-health | mapreduce with|without | hourly | top | quantiles" >&2
        exit 2
        ;;
esac
