#!/usr/bin/env bash
# Полный цикл Части 1: сборка jar -> генерация -> загрузка в HDFS -> fsck -> MR-задачи.
# Запускается ВНУТРИ контейнера hadoop-namenode (через docker exec).
set -euo pipefail

echo "===== 1. Ждём выхода NameNode из safemode и 3 живых DataNode ====="
for i in $(seq 1 120); do
  LIVE=$(hdfs dfsadmin -report 2>/dev/null | grep -cE "^Name: [0-9]" || true)
  SAFE=$(hdfs dfsadmin -safemode get 2>/dev/null || echo "unknown")
  echo "[$i] live-dn-lines=$LIVE safemode=$SAFE"
  if [ "$SAFE" = "OFF" ] && [ "$LIVE" -ge 3 ]; then break; fi
  sleep 5
done

echo "===== 2. Ждём init-сервисы (datagen + hdfs-init) ====="
for i in $(seq 1 240); do
  if hdfs dfs -test -e /data/events/events.csv 2>/dev/null; then
    echo "events.csv появился в HDFS"
    break
  fi
  sleep 10
done

echo "===== 3. HDFS: список и размер файла ====="
hdfs dfs -ls -h /data/events/

echo "===== 4. fsck: блоки и расположение реплик ====="
hdfs fsck /data/events/events.csv -files -blocks -locations | tail -60

echo "===== 5. MR-задача С combiner ====="
bash /scripts/run_mr_job.sh with

echo "===== 6. MR-задача БЕЗ combiner ====="
bash /scripts/run_mr_job.sh without

echo "ALL_STEPS_DONE"
