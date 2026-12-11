#!/bin/bash
set -euo pipefail
for i in $(seq 1 180); do
 if hdfs dfsadmin -report 2>/dev/null | grep -q 'Live datanodes (3)' && hdfs dfsadmin -safemode get 2>/dev/null | grep -q OFF; then break; fi
 sleep 2
done
hdfs dfsadmin -report | grep 'Live datanodes (3)'
hdfs dfsadmin -safemode wait
hdfs dfs -mkdir -p /events
if ! hdfs dfs -test -e /events/events.csv; then
 python3 /lab/generate.py /tmp/events.csv
 hdfs dfs -put -f /tmp/events.csv /events/events.tmp
 hdfs dfs -mv /events/events.tmp /events/events.csv
fi
hdfs dfs -ls -h /events
