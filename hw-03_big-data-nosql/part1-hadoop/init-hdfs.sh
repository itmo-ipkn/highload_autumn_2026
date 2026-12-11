#!/usr/bin/env bash
set -euo pipefail

TARGET=/data/events/events.csv
SIZE_MB="${SIZE_MB:-240}"

echo ">> Жду, пока поднимется NameNode и подключатся 3 DataNode..."
until report="$(hdfs dfsadmin -report 2>/dev/null || true)"; grep -q "Live datanodes (3)" <<<"$report"; do
  sleep 3
done

echo ">> Жду выхода NameNode из safe mode..."
hdfs dfsadmin -safemode wait

hdfs dfs -mkdir -p /data/events /out

if hdfs dfs -test -e "$TARGET"; then
  echo ">> $TARGET уже существует, пропускаю загрузку"
  exit 0
fi

echo ">> Генерирую ~${SIZE_MB} МБ и сразу пишу в HDFS (без временного файла на диске)..."
java -cp /opt/jobs/part1-hadoop.jar lab.EventGenerator "$SIZE_MB" | hdfs dfs -put - "$TARGET"

hdfs dfs -ls -h /data/events
echo ">> Готово"