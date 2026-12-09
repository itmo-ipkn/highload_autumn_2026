#!/usr/bin/env bash
set -euo pipefail

ready=false
for attempt in $(seq 1 90); do
  if hdfs dfsadmin -report 2>/dev/null | grep 'Live datanodes (3):' >/dev/null &&
     hdfs dfsadmin -safemode get 2>/dev/null | grep 'OFF' >/dev/null; then
    ready=true
    break
  fi
  sleep 2
done
if [ "$ready" != true ]; then
  echo 'HDFS did not become ready with three live DataNodes' >&2
  exit 1
fi

if [ ! -f /dataset/metadata.env ]; then
  /opt/lab/events generate /dataset 200
fi
cd /dataset
source metadata.env
test "$BYTES" -ge 209715200
echo "$SHA256  events.csv" | sha256sum -c -
hdfs dfs -mkdir -p /lab/input /lab/output
if ! hdfs dfs -test -e /lab/input/events.csv; then
  if hdfs dfs -test -e /lab/input/events.csv.uploading; then
    hdfs dfs -rm /lab/input/events.csv.uploading
  fi
  hdfs dfs -put events.csv /lab/input/events.csv.uploading
  hdfs dfs -mv /lab/input/events.csv.uploading /lab/input/events.csv
fi
test "$(hdfs dfs -stat '%b' /lab/input/events.csv)" -eq "$BYTES"
hdfs dfs -setrep -w 3 /lab/input/events.csv
hdfs fsck /lab/input/events.csv -files -blocks -locations
cat metadata.env
