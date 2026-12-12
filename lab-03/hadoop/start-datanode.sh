#!/usr/bin/env bash
set -euo pipefail

: "${HADOOP_CONF_DIR:=/opt/hadoop/etc/hadoop}"
export HADOOP_CONF_DIR

echo "[datanode $(hostname)] starting DataNode in foreground"
exec hdfs datanode
