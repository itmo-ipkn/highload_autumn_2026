#!/bin/bash
set -euo pipefail               

if [ -f /data/namenode/current/VERSION ]; then
    echo "NameNode уже отформатирован, пропускаем"
    exit 0
fi

/opt/hadoop/bin/hdfs namenode -format -nonInteractive