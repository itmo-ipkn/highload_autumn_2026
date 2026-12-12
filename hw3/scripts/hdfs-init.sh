#!/bin/bash

set -euo pipefail

echo "Waiting for HDFS..."

ready=false

for ((i=0; i<60; i++)); do
    if hdfs dfsadmin -safemode get 2>/dev/null \
        | grep -q "Safe mode is OFF" \
        && hdfs dfsadmin -report 2>/dev/null \
        | grep -q "Live datanodes (3)"; then
        ready=true
        break
    fi

    sleep 5
done

if [ "$ready" != "true" ]; then
    echo "HDFS initialization timeout"
    exit 1
fi

echo "HDFS is ready"

echo "Creating directory..."
hdfs dfs -mkdir -p /events

echo "Uploading events.csv..."
hdfs dfs -put -f /data/events.csv /events/events.csv

echo "Checking uploaded file..."
hdfs dfs -ls -h /events

echo "Checking blocks..."
hdfs fsck /events/events.csv -files -blocks -locations

echo "HDFS initialization completed"
