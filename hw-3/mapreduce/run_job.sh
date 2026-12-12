#!/bin/sh

set -eu

mode="${1:-}"
case "$mode" in
  with-combiner|without-combiner) ;;
  *)
    echo "Usage: $0 with-combiner|without-combiner" >&2
    exit 2
    ;;
esac

output="/output/events-$mode"
hdfs dfs -rm -r -f "$output"

set -- mapred streaming \
  -D mapreduce.framework.name=local \
  -D mapreduce.job.reduces=1 \
  -input /data/events.csv \
  -output "$output" \
  -mapper "python /opt/mapreduce/mapper.py" \
  -reducer "python /opt/mapreduce/reducer.py"

if [ "$mode" = "with-combiner" ]; then
  set -- "$@" -combiner "python /opt/mapreduce/reducer.py"
fi

exec "$@"
