#!/usr/bin/env bash
set -euo pipefail

if [[ ! -f /data/name/current/VERSION ]]; then
    hdfs namenode -format -nonInteractive
fi
exec hdfs namenode
