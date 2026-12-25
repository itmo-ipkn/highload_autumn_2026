#!/bin/bash
set -euo pipefail

name=${1:-combiner}
case $name in
  combiner) combiner=(-combiner "mapreduce reduce") ;;
  no-combiner) combiner=() ;;
  *) echo "usage: run-job.sh combiner|no-combiner" >&2; exit 1 ;;
esac

output=/output/$name
hdfs dfs -rm -r -f -skipTrash "$output" >/dev/null

if ! hadoop jar /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-*.jar \
  -D mapreduce.job.name="events-$name" \
  -D mapreduce.job.reduces=1 \
  -files /usr/local/bin/mapreduce \
  -input /data/events.csv \
  -output "$output" \
  -mapper "mapreduce map" \
  "${combiner[@]}" \
  -reducer "mapreduce reduce" >/tmp/job.log 2>&1; then
  cat /tmp/job.log
  exit 1
fi

echo "== $name"
grep -E 'completed successfully|Launched map|Map input records|Map output records|Combine (in|out)put records|Reduce (in|out)put records|Reduce shuffle bytes|Malformed' /tmp/job.log | sed -E 's/^.*INFO +[^ ]+ - //; s/^[[:space:]]+//'
hdfs dfs -cat "$output/part-*"
