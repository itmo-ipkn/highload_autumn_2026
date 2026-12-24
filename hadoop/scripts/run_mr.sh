#!/usr/bin/env bash
set -euo pipefail
NAME="${1:-with-combiner}"
USE_COMBINER="${2:-true}"
INPUT="${3:-/input/events.csv}"
OUTPUT="/output/${NAME}"

echo ">>> Running EventStats: output=${OUTPUT}, eventstats.combiner=${USE_COMBINER}"
hadoop jar /opt/hadoop-lab/hadoop-lab.jar com.example.hadoop.EventStats \
    -D eventstats.combiner="${USE_COMBINER}" \
    "${INPUT}" "${OUTPUT}" 2>&1 | grep -vE '^SLF4J|log4j:WARN|^WARNING' || true

echo ">>> Result (${OUTPUT}/part-r-*):"
hdfs dfs -cat "${OUTPUT}/part-r-*" | sort
