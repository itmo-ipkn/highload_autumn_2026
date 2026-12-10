#!/bin/bash
set -euo pipefail

directory=/netinventory/input
destination=$directory/events.csv
if hdfs dfs -test -e "$destination"; then
    hdfs dfs -ls "$destination"
    exit 0
fi

for ((attempt=1; attempt<=30; attempt++)); do
    report=$(hdfs dfsadmin -report -live)
    if grep -Fq 'Live datanodes (3)' <<< "$report"; then
        break
    fi
    if (( attempt == 30 )); then
        echo 'Three live DataNodes are required for the first upload.' >&2
        exit 1
    fi
    sleep 2
done
timeout 60 hdfs dfsadmin -safemode wait

data=$(mktemp)
trap 'rm -f "$data"' EXIT
python3 /lab/hadoop/generate_events.py "$data"
hdfs dfs -mkdir -p "$directory"
hdfs dfs -put -f "$data" "$directory/.events.upload"
hdfs dfs -mv "$directory/.events.upload" "$destination"
hdfs dfs -ls "$destination"
