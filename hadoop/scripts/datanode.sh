#!/usr/bin/env bash
set -euo pipefail

echo "[datanode] Starting DataNode on $(hostname)"
exec hdfs datanode
