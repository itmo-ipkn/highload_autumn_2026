#!/usr/bin/env bash
set -euo pipefail
for attempt in {1..90}; do
    if hdfs dfsadmin -report 2>/dev/null | grep -q 'Live datanodes (3)'; then
        break
    fi
    sleep 2
done
hdfs dfsadmin -report | grep 'Live datanodes (3)'
hdfs dfsadmin -safemode wait

if ! hdfs dfs -test -e /events/events.csv; then
    java -cp /opt/lab/events.jar Generate /data/generated 220200960
    hdfs dfs -mkdir -p /events
    hdfs dfs -put -f /data/generated/events.csv /events/events.csv.uploading
    hdfs dfs -mv /events/events.csv.uploading /events/events.csv
fi
hdfs dfs -setrep -w 3 /events/events.csv
hdfs fsck /events/events.csv -files -blocks -locations
cat /data/generated/expected.tsv /data/generated/generation.txt
