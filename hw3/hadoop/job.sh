#!/bin/bash
set -euo pipefail

case "${1:-}" in
    with) combiner=(-combiner 'awk -f sum.awk') ;;
    without) combiner=() ;;
    *) echo "Usage: job.sh with|without" >&2; exit 2 ;;
esac

jars=(/opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-*.jar)
test -f "${jars[0]}"
output=/results/${1}-$(date +%s)-$$
hadoop jar "${jars[0]}" \
    -files /lab/mapper.awk,/lab/sum.awk \
    -input /input/events.csv \
    -output "$output" \
    -mapper 'awk -f mapper.awk' \
    -reducer 'awk -f sum.awk' \
    "${combiner[@]}" >&2
hdfs dfs -cat "$output/part-00000"
