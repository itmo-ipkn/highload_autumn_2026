#!/usr/bin/env bash
set -euo pipefail

timeout 120 hdfs dfsadmin -safemode wait
for attempt in {1..30}; do
    if hdfs dfsadmin -report -live | grep '^Live datanodes (3)'; then
        break
    fi
    if [[ $attempt == 30 ]]; then
        echo "Expected three live DataNodes" >&2
        exit 1
    fi
    sleep 2
done

input=/input/events.csv
if hdfs dfs -test -e "$input"; then
    hdfs dfs -ls "$input"
    exit 0
fi
hdfs dfs -mkdir -p /input
python3 generate.py > /tmp/events.csv
hdfs dfs -put -f /tmp/events.csv "$input"
hdfs dfs -ls "$input"
