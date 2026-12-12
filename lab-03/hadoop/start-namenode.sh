#!/usr/bin/env bash

set -euo pipefail

: "${HADOOP_CONF_DIR:=/opt/hadoop/etc/hadoop}"
: "${DFS_NAME_DIR:=/hadoop/dfs/name}"
export HADOOP_CONF_DIR

if [ ! -s "${DFS_NAME_DIR}/current/VERSION" ]; then
  echo "[namenode] ${DFS_NAME_DIR}/current/VERSION missing -> formatting NameNode"
  hdfs namenode -format -nonInteractive -force
else
  echo "[namenode] existing cluster found in ${DFS_NAME_DIR}, skipping format"
fi

echo "[namenode] starting NameNode in foreground"
exec hdfs namenode
