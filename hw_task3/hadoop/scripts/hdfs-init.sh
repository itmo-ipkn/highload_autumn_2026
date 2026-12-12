#!/usr/bin/env bash
# One-shot: wait for the cluster, create directories, upload the generated CSV into HDFS.
set -euo pipefail

echo "waiting for NameNode to leave safe mode..."
hdfs dfsadmin -safemode wait

for i in $(seq 1 60); do
  live=$(hdfs dfsadmin -report -live 2>/dev/null | sed -n 's/^Live datanodes (\([0-9]*\)).*/\1/p')
  echo "live datanodes: ${live:-0}/3"
  [ "${live:-0}" -ge 3 ] && break
  sleep 2
done

hdfs dfs -mkdir -p /data/events /data/expected /out
if hdfs dfs -test -e /data/events/events.csv; then
  echo "/data/events/events.csv already in HDFS, skipping upload"
else
  echo "uploading $(du -h /gen/events.csv | cut -f1) into HDFS (replication=3, blocksize=32MiB)..."
  hdfs dfs -put /gen/events.csv /data/events/events.csv._COPYING_TMP
  hdfs dfs -mv /data/events/events.csv._COPYING_TMP /data/events/events.csv
  hdfs dfs -put -f /gen/expected.json /data/expected/expected.json
fi

hdfs dfs -ls -h /data/events
hdfs fsck /data/events/events.csv | tail -n 25
