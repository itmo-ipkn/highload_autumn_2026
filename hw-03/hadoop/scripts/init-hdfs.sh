#!/bin/bash
# Одноразовая инициализация HDFS: ждёт кластер, создаёт каталоги и загружает файл с событиями.
set -euo pipefail

SRC=/gen/events.csv
DST=/data/events/events.csv

echo "Жду выхода NameNode из safe mode..."
until hdfs dfsadmin -safemode get 2>/dev/null | grep -q "OFF"; do sleep 3; done

echo "Жду регистрации трёх DataNode..."
until [ "$(hdfs dfsadmin -report -live 2>/dev/null | grep -c '^Name:')" -ge 3 ]; do sleep 3; done

hdfs dfs -mkdir -p /data/events /results

if hdfs dfs -test -e "$DST"; then
  echo "$DST уже загружен"
else
  hdfs dfs -put "$SRC" "$DST"
fi

hdfs dfs -ls -h /data/events
hdfs fsck "$DST" -files -blocks 2>/dev/null | grep -E "Total blocks|Default replication|Average block replication|is HEALTHY"
