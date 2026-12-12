#!/usr/bin/env bash
set -euo pipefail

mode=${1:?Specify plain, combined or degraded}

case "$mode" in
  plain) combiner=() ;;
  combined|degraded) combiner=(-combiner 'python3 reducer.py') ;;
  *) echo "Unknown mode: $mode" >&2; exit 2 ;;
esac

output="/results/${mode}-$(date +%s%N)"

hadoop jar /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.4.1.jar \
  -D "mapreduce.job.name=events-${mode}" \
  -D mapreduce.job.reduces=1 \
  -files /work/hadoop/mapper.py,/work/hadoop/reducer.py \
  -mapper 'python3 mapper.py' \
  "${combiner[@]}" \
  -reducer 'python3 reducer.py' \
  -input /events/events.csv \
  -output "$output"

echo "RESULT_PATH=$output"
hdfs dfs -cat "$output/part-*"
