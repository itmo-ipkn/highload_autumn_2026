#!/bin/bash
set -e

HDFS_PATH=/data/events.csv
LOCAL_CSV=/data/events.csv
MIN_BYTES=$((200 * 1024 * 1024))

until hdfs dfs -ls / >/dev/null 2>&1; do
    echo "Waiting for HDFS..."
    sleep 3
done

if [[ ! -f "$LOCAL_CSV" ]] || [[ $(wc -c < "$LOCAL_CSV") -lt $MIN_BYTES ]]; then
  python3 /scripts/generate_events.py -o "$LOCAL_CSV" --min-mb 200
else
  echo "Local CSV OK, skip generate"
fi

if hdfs dfs -test -e "$HDFS_PATH" 2>/dev/null; then
  echo "HDFS $HDFS_PATH already exists, skip put"
else
  hdfs dfs -mkdir -p /data
  hdfs dfs -put -f "$LOCAL_CSV" "$HDFS_PATH"
fi

hdfs dfs -ls -h "$HDFS_PATH"
