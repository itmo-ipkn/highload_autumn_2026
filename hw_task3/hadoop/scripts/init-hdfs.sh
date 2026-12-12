#!/bin/bash

set -euo pipefail

echo "Waiting for HDFS and three DataNodes..."

until hdfs dfsadmin -report 2>/dev/null | grep -q "Live datanodes (3)"; do
    sleep 3
done

hdfs dfsadmin -safemode wait

if hdfs dfs -test -e /input/events.csv; then
    echo "Dataset already exists."
    exit 0
fi

echo "Generating dataset..."
python3 /app/generate_data.py /tmp/events.csv

echo "Uploading dataset to HDFS..."
hdfs dfs -mkdir -p /input
hdfs dfs -put -f /tmp/events.csv /input/events.csv

rm /tmp/events.csv

hdfs dfs -ls -h /input

echo "HDFS initialization completed."