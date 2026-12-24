#!/usr/bin/env bash
set -euo pipefail

if [ ! -f /opt/hadoop/data/namenode/current/VERSION ]; then
    echo "[namenode] Formatting fresh NameNode..."
    hdfs namenode -format -force
fi
echo "[namenode] Starting NameNode on namenode:9000 (HTTP 9870)"
exec hdfs namenode
