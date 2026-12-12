#!/usr/bin/env bash
# Одноразовый init: ждёт datagen, кладёт events.csv в HDFS, создаёт каталоги.
set -euo pipefail

# Конфиги кластера лежат в /opt/hadoop-etc (volume) — копируем в конфиг-каталог
cp /opt/hadoop-etc/*.xml /opt/hadoop/etc/hadoop/

HDFS_BIN="hdfs"
TARGET_DIR="/data/events"
TARGET_FILE="${TARGET_DIR}/events.csv"
LOCAL_FILE="/data/shared/events.csv"

echo "[hdfs-init] waiting for namenode safemode exit..."
for i in $(seq 1 120); do
  if $HDFS_BIN dfsadmin -safemode get 2>/dev/null | grep -q OFF; then
    break
  fi
  if $HDFS_BIN dfsadmin -safemode get 2>/dev/null | grep -q "OFF"; then
    break
  fi
  sleep 5
done

echo "[hdfs-init] waiting for datagen to finish..."
for i in $(seq 1 240); do
  if [ -f "/data/shared/datagen.done" ] && [ -s "$LOCAL_FILE" ]; then
    break
  fi
  sleep 5
done
test -s "$LOCAL_FILE" || { echo "[hdfs-init] events.csv is missing"; exit 1; }
echo "[hdfs-init] local file size: $(du -h "$LOCAL_FILE" | cut -f1)"

echo "[hdfs-init] creating HDFS dirs"
$HDFS_BIN dfs -mkdir -p /data/events
$HDFS_BIN dfs -mkdir -p /jobs/jars
$HDFS_BIN dfs -mkdir -p /jobs/out
$HDFS_BIN dfs -chmod -R 777 /data /jobs

echo "[hdfs-init] copying events.csv to HDFS (this may take a while)..."
$HDFS_BIN dfs -put -f "$LOCAL_FILE" "$TARGET_FILE"

echo "[hdfs-init] HDFS listing:"
$HDFS_BIN dfs -ls -h "$TARGET_DIR"

echo "[hdfs-init] waiting for all 3 datanodes to report..."
for i in $(seq 1 60); do
  LIVE=$($HDFS_BIN dfsadmin -report 2>/dev/null | grep -oE "Live datanodes \([0-9]+\)" | grep -oE "[0-9]+" || true)
  echo "[hdfs-init] live datanodes: ${LIVE:-unknown}"
  if [ "${LIVE:-0}" -ge 3 ] 2>/dev/null; then break; fi
  sleep 5
done

# Убираем недозаполненные реплики: форсируем перераспределение, если файл успел записаться до старта DN
$HDFS_BIN dfs -setrep -w 3 "$TARGET_FILE" || true

echo "[hdfs-init] HDFS_INIT_DONE"
