#!/usr/bin/env bash
# Блоки и реплики файла: то, что идёт на скриншот части 1.
set -euo pipefail

HDFS_PATH="${1:-/data/events.csv}"

hdfs fsck "$HDFS_PATH" -files -blocks -locations
