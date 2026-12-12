#!/bin/sh
set -eu
cd "$(dirname "$0")"

hdfs() { docker compose exec -T namenode hdfs "$@"; }

case "${1:-}" in
    hdfs-health)
        hdfs fsck /input/events.csv -files -blocks -locations
        ;;
    *)
        echo "Usage: $0 hdfs-health" >&2
        exit 2
        ;;
esac
