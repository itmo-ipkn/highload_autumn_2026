#!/usr/bin/env bash
set -euo pipefail

if ! timeout 300 bash -c '
  until hdfs dfsadmin -report -live 2>/dev/null | grep -q "Live datanodes (3):"; do
    sleep 3
  done
  hdfs dfsadmin -safemode wait
'; then
  echo 'HDFS initialization failed while waiting for three DataNodes.' >&2
  exit 1
fi

input=/hw3/input/events.csv
hdfs dfs -mkdir -p /hw3/input /hw3/output
if ! hdfs dfs -test -f "$input"; then
  work_dir=$(mktemp -d)
  staging="/hw3/input/.events-${work_dir##*/}.csv"
  cleanup() {
    hdfs dfs -rm -f -skipTrash "$staging" "$staging._COPYING_" >/dev/null 2>&1 || true
    rm -rf -- "$work_dir"
  }
  trap cleanup EXIT

  events-generator > "$work_dir/events.csv"
  sha256sum "$work_dir/events.csv" | awk '{print "source_sha256=" $1}'
  hdfs dfs -put "$work_dir/events.csv" "$staging"
  if ! hdfs dfs -mv "$staging" "$input"; then
    hdfs dfs -test -f "$input"
  fi
else
  echo "Reusing $input"
fi

size=$(hdfs dfs -stat '%b' "$input")
if (( size < 200 * 1024 * 1024 )); then
  echo "Dataset is too small: $size bytes in $input" >&2
  exit 1
fi
echo "HDFS ready: $input bytes=$size"
