#!/bin/bash
# Отчёт о блоках файла с событиями. В fsck реплики подписаны IP-адресами,
# поэтому сначала печатается соответствие «IP — DataNode» и состояние узлов.
# Из вывода убраны идентификаторы хранилищ и раздел про erasure coding (он не используется).
set -euo pipefail

echo "=== DataNode (hdfs dfsadmin -report) ==="
hdfs dfsadmin -report 2>/dev/null | grep -E '^(Live datanodes|Dead datanodes|Name:|Hostname:|Num of Blocks:)' \
  | sed -e 's/^Name:/\nName:/'
echo
echo "=== hdfs fsck /data/events/events.csv -files -blocks -locations ==="
hdfs fsck /data/events/events.csv -files -blocks -locations 2>/dev/null \
  | sed -E -e 's/,DS-[0-9a-f-]+,DISK//g' -e '/^Erasure Coded Block Groups/,/^ Blocks queued for replication/d'
