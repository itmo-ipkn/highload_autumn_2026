#!/usr/bin/env bash
set -euo pipefail

for attempt in $(seq 1 90); do
  live=$(hdfs dfsadmin -report 2>/dev/null | awk '/Live datanodes/ { gsub(/[^0-9]/, "", $3); print $3 }')
  if [[ "$live" == "3" ]]; then break; fi
  if [[ "$attempt" == "90" ]]; then echo "Expected three live DataNodes" >&2; exit 1; fi
  sleep 2
done

hdfs dfs -mkdir -p /lab/input
remote=/lab/input/events.csv
existing=$(hdfs dfs -stat %b "$remote" 2>/dev/null || true)
if [[ -n "$existing" && "$existing" -ge 200000000 ]]; then
  echo "HDFS input already present: $existing bytes"
  exit 0
fi

local_file=/tmp/lab-data/events.csv
if [[ ! -f "$local_file" || $(stat -c %s "$local_file") -lt 200000000 ]]; then
  node /opt/lab/dist/generate.js "$local_file" 200000000
fi
hdfs dfs -rm -f /lab/input/events.csv.tmp || true
hdfs dfs -put "$local_file" /lab/input/events.csv.tmp
hdfs dfs -rm -f "$remote" || true
hdfs dfs -mv /lab/input/events.csv.tmp "$remote"
hdfs dfs -ls "$remote"
