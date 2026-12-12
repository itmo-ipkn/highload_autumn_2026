#!/bin/bash
set -euo pipefail

jars=(/opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-*.jar)
test -f "${jars[0]}"
output=/results/without-$(date +%s)-$$
hadoop jar "${jars[0]}" \
    -files /lab/mapper.awk,/lab/sum.awk \
    -input /input/events.csv \
    -output "$output" \
    -mapper 'awk -f mapper.awk' \
    -reducer 'awk -f sum.awk' >&2
hdfs dfs -cat "$output/part-00000"
