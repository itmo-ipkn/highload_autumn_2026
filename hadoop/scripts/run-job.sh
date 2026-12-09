#!/usr/bin/env bash
set -euo pipefail
mode=${1:-both}
case "$mode" in
  both) modes=(without with) ;;
  without|with|degraded) modes=("$mode") ;;
  *) echo 'Expected both, without, with, or degraded' >&2; exit 1 ;;
esac

mkdir -p /evidence
source /dataset/metadata.env
streaming_jar=$(find "$HADOOP_HOME/share/hadoop/tools/lib" -name 'hadoop-streaming-*.jar' -print -quit)
test -n "$streaming_jar"

for current in "${modes[@]}"; do
  output="/lab/output/$current"
  if hdfs dfs -test -e "$output"; then
    hdfs dfs -rm -r "$output"
  fi
  args=(
    -D "mapreduce.job.name=events-$current"
    -input /lab/input/events.csv
    -output "$output"
    -mapper '/opt/lab/events map'
    -reducer '/opt/lab/events reduce'
  )
  if [ "$current" != without ]; then
    args+=(-combiner '/opt/lab/events reduce')
  fi
  hadoop jar "$streaming_jar" "${args[@]}" 2>&1 | tee "/evidence/$current.log"
  hdfs dfs -cat "$output/part-*" | LC_ALL=C sort > "/evidence/$current.tsv"
  diff -u /dataset/expected.tsv "/evidence/$current.tsv"
  actual_bad=$(sed -n 's/^[[:space:]]*BadRows=//p' "/evidence/$current.log" | tail -1)
  test "$actual_bad" -eq "$BAD_ROWS"
  echo "PASS: $current totals and BadRows match reference"
  cat "/evidence/$current.tsv"
done

if [ "$mode" = both ]; then
  diff -u /evidence/without.tsv /evidence/with.tsv
  for current in without with; do
    echo "=== $current ==="
    grep -E 'Map output records=|Reduce input records=|Combine input records=|Combine output records=|BadRows=' "/evidence/$current.log" | tail -5
  done
fi
