#!/usr/bin/env bash
set -euo pipefail

input=/events/events.csv
if hdfs dfs -test -s "$input"; then
    printf 'Input already exists: %s\n' "$input"
    exit 0
fi

deadline=$((SECONDS + 180))
while :; do
    if report=$(timeout 15 hdfs dfsadmin -report -live) &&
        [[ $report == *'Live datanodes (3):'* && $report != *'Safe mode is ON'* ]]; then
        break
    fi
    if (( SECONDS >= deadline )); then
        printf 'Timed out waiting for three live DataNodes and writable HDFS\n' >&2
        exit 1
    fi
    sleep 2
done

local_file=$(mktemp)
staging="/events/.${local_file##*/}.csv"
trap 'rm -f "$local_file"' EXIT

python3 /lab/hadoop/generate_events.py "$local_file"
hdfs dfs -mkdir -p /events
trap 'rm -f "$local_file"; hdfs dfs -rm -f -skipTrash "$staging" >/dev/null 2>&1 || true' EXIT
hdfs dfs -put "$local_file" "$staging"
timeout 120 hdfs dfs -setrep -w 3 "$staging"
hdfs dfs -mv "$staging" "$input"
trap 'rm -f "$local_file"' EXIT
hdfs dfs -ls "$input"
