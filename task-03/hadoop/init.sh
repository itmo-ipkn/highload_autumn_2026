#!/usr/bin/env bash
set -euo pipefail

ready=0

for attempt in $(seq 1 120); do
  if hdfs dfsadmin -report 2>/dev/null | grep -q 'Live datanodes (3)'; then
    ready=1
    break
  fi

  sleep 2
done

if [ "$ready" != 1 ]; then
  echo 'Three DataNodes did not become ready' >&2
  exit 1
fi

hdfs dfsadmin -safemode wait

if [ ! -f /data/manifest.json ]; then
  python3 /work/hadoop/generate.py --output /data/events.csv --manifest /data/manifest.json
fi

hdfs dfs -mkdir -p /events /results

if ! hdfs dfs -test -e /events/events.csv; then
  hdfs dfs -put -f /data/events.csv /events/events.csv.uploading
  hdfs dfs -mv /events/events.csv.uploading /events/events.csv
fi

hdfs dfs -setrep -w 3 /events/events.csv
hdfs dfs -stat 'bytes=%b blocksize=%o replication=%r' /events/events.csv
cat /data/manifest.json
