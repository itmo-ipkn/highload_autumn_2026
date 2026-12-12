#!/bin/sh
set -eu
cd "$(dirname "$0")"

hdfs() { docker compose exec -T namenode hdfs "$@"; }

case "${1:-}" in
    hdfs-health)
        hdfs fsck /input/events.csv -files -blocks -locations
        ;;
    mapreduce)
        docker compose exec -T namenode bash /lab/job.sh
        ;;
    *)
        echo "Usage: $0 hdfs-health | mapreduce" >&2
        exit 2
        ;;
esac
