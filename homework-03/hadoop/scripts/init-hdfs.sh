#!/usr/bin/env bash
set -euo pipefail

LOCAL_FILE="${LOCAL_FILE:-/events/events.csv}"
HDFS_FILE="${HDFS_FILE:-/data/events.csv}"

mkdir -p /artifacts
hdfs dfs -mkdir -p "$(dirname "$HDFS_FILE")"

LOCAL_SIZE="$(stat -c %s "$LOCAL_FILE")"
if hdfs dfs -test -e "$HDFS_FILE"; then
    HDFS_SIZE="$(hdfs dfs -stat %b "$HDFS_FILE")"
else
    HDFS_SIZE=0
fi

if [[ "$LOCAL_SIZE" != "$HDFS_SIZE" ]]; then
    hdfs dfs -put -f "$LOCAL_FILE" "$HDFS_FILE"
else
    echo "HDFS file is unchanged; skipping upload"
fi

hdfs dfs -setrep -w 3 "$HDFS_FILE"
cat "${LOCAL_FILE%.csv}.meta.json"
hdfs dfs -stat 'bytes=%b block_size=%o replication=%r path=%n' "$HDFS_FILE"
hdfs fsck "$HDFS_FILE" -files -blocks -locations | sudo tee /artifacts/fsck.txt
