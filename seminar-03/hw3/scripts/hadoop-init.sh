#!/usr/bin/env bash
# One-shot HDFS setup, run by the `hadoop-init` service.
#
#   1. wait until the NameNode has registered all three DataNodes
#   2. create the HDFS directories used by the demo
#   3. generate the events file and load it into HDFS
#
# The script is idempotent: if /data/events.csv already exists nothing is done,
# so a second `docker compose up` does not reload 10M rows.
set -euo pipefail

ROWS="${HDFS_ROWS:-10000000}"
IN_DIR=/data
# The generated file is transient: it only exists to be put into HDFS, so it is
# written to the container's writable layer. Named volumes are created root-owned
# by the Docker daemon while the image runs as uid 1000 (hadoop), so a volume mount
# here would not be writable by the service user.
LOCAL=/tmp/events.csv

echo "== waiting for 3 live DataNodes =="
for i in $(seq 1 120); do
  if hdfs dfsadmin -report 2>/dev/null | grep -q "Live datanodes (3"; then
    break
  fi
  sleep 5
done
hdfs dfsadmin -report | grep -E "Live datanodes|Maximum use"

echo "== HDFS directories =="
hdfs dfs -mkdir -p /data /output /user
hdfs dfs -chmod a+w /data /output /user

if hdfs dfs -test -e "$IN_DIR/events.csv"; then
  echo "events.csv already loaded, skipping the generation and the put"
else
  echo "== generating $ROWS rows =="
  python /opt/stream/generate_events.py "$ROWS" "$LOCAL"
  echo "== putting $LOCAL into $IN_DIR/events.csv =="
  hdfs dfs -put "$LOCAL" "$IN_DIR/events.csv"
fi

hdfs dfs -ls "$IN_DIR"
hdfs dfs -du -h "$IN_DIR/events.csv"
echo "== HDFS setup done =="
