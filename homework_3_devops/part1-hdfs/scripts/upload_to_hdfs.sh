#!/usr/bin/env bash
# Кладём сгенерированный CSV в HDFS. Идемпотентно: повторный запуск перезаписывает файл.
set -euo pipefail

LOCAL_FILE="${LOCAL_FILE:-/work/events.csv}"
HDFS_PATH="${HDFS_PATH:-/data/events.csv}"

bash /scripts/wait_for_hdfs.sh

if [ ! -f "$LOCAL_FILE" ]; then
  echo "[upload] нет файла $LOCAL_FILE" >&2
  exit 1
fi

# идемпотентность: если в HDFS уже лежит файл того же размера — не гоняем 210 МБ повторно
if hdfs dfs -test -e "$HDFS_PATH"; then
  remote_bytes=$(hdfs dfs -stat "%b" "$HDFS_PATH" 2>/dev/null || echo 0)
  local_bytes=$(wc -c < "$LOCAL_FILE" | tr -d ' ')
  if [ "$remote_bytes" = "$local_bytes" ]; then
    echo "[upload] $HDFS_PATH уже в HDFS ($local_bytes байт), пропускаю"
    exit 0
  fi
fi

echo "[upload] $LOCAL_FILE ($(du -h "$LOCAL_FILE" | cut -f1)) -> hdfs://${HDFS_PATH}"
hdfs dfs -mkdir -p "$(dirname "$HDFS_PATH")"
hdfs dfs -put -f "$LOCAL_FILE" "$HDFS_PATH"

echo "[upload] в HDFS:"
hdfs dfs -ls -h "$HDFS_PATH"
hdfs dfs -du -h "$HDFS_PATH"
