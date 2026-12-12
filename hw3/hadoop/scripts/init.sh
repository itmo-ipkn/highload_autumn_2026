#!/usr/bin/env bash

set -euo pipefail

LOCAL_FILE="/generated/events.csv"
HDFS_DIR="/data/input"
HDFS_FILE="${HDFS_DIR}/events.csv"

# Ожидание DataNode
for attempt in {1..60}; do

    if hdfs dfsadmin -report | grep -F "Live datanodes (3):" >/dev/null; then
        echo "All DataNodes are available"
        break
    fi

    if [ "$attempt" -eq 60 ]; then
        echo "DataNodes startup timeout"
        exit 1
    fi

    sleep 3

done

# Ожидание выхода из Safe Mode
timeout 180 hdfs dfsadmin -safemode wait

# Проверка локального файла
if [ ! -s "$LOCAL_FILE" ]; then
    echo "CSV file does not exist or is empty"
    exit 1
fi

# Создание директории в HDFS
hdfs dfs -mkdir -p "$HDFS_DIR"

# Загрузка файла
hdfs dfs -put -f "$LOCAL_FILE" "$HDFS_FILE"

# Проверка размера
LOCAL_SIZE=$(stat -c %s "$LOCAL_FILE")

HDFS_SIZE=$(hdfs dfs -stat %b "$HDFS_FILE")

if [ "$LOCAL_SIZE" -ne "$HDFS_SIZE" ]; then
    echo "File size mismatch"
    exit 1
fi

echo "File uploaded successfully"
echo "Local size: $LOCAL_SIZE bytes"
echo "HDFS size: $HDFS_SIZE bytes"

# Проверка распределения блоков
hdfs dfs -ls -h "$HDFS_DIR"

hdfs fsck "$HDFS_FILE" -files -blocks -locations
