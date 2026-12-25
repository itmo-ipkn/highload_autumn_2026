#!/bin/bash
set -euo pipefail

until [ "$(hdfs dfsadmin -report -live | grep -c '^Name:')" -eq 3 ]; do
  sleep 3
done
hdfs dfsadmin -safemode wait
hdfs dfs -mkdir -p /data /output

if ! hdfs dfs -test -e /data/events.csv; then
  generate -count "$EVENTS_COUNT" | hdfs dfs -put - /data/events.csv
fi
hdfs dfs -ls /data
