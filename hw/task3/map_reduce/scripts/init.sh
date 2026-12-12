#!/bin/bash
# scripts/init.sh — идемпотентная инициализация HDFS.
# Запускается одноразовым сервисом hdfs-init после старта NameNode и DataNode.
set -e

echo "Waiting for NameNode RPC..."
# Сначала ждём открытия TCP-порта: RPC-клиент при старте NameNode может
# надолго зависнуть в retry, если порт ещё не слушается.
until (exec 3<>/dev/tcp/namenode/9000) 2>/dev/null; do
    sleep 2
done
exec 3>&-
echo "NameNode port is open."

until hdfs dfsadmin -safemode get >/dev/null 2>&1; do
    sleep 2
done

echo "Waiting for NameNode to leave safe mode..."
until hdfs dfsadmin -safemode get 2>/dev/null | grep -q "Safe mode is OFF"; do
    echo "  still in safe mode..."
    sleep 2
done

# Ждём регистрации всех трёх DataNode, иначе -setrep -w 3 может зависнуть.
echo "Waiting for 3 live DataNodes..."
until hdfs dfsadmin -report 2>/dev/null | grep -q "Live datanodes (3)"; do
    hdfs dfsadmin -report 2>/dev/null | grep -E "^Live datanodes" || true
    sleep 2
done
echo "DataNodes registered: 3"

# Каталоги в HDFS (идемпотентно)
hdfs dfs -mkdir -p /hdfs/data /hdfs/output

# Загрузка CSV. -f делает повторный запуск безопасным.
echo "Copying data to HDFS..."
hdfs dfs -copyFromLocal -f /data/events.csv /hdfs/data/events.csv

# Репликация = 3 (ждём завершения)
echo "Setting replication to 3..."
hdfs dfs -setrep -R -w 3 /hdfs/data/events.csv

echo "HDFS initialization complete."
echo "================================="
hdfs dfs -ls -h /hdfs/data
echo "================================="
