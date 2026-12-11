#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 3 ]]; then
  echo 'Usage: events-mapreduce {no-combiner|with-combiner} INPUT OUTPUT' >&2
  exit 2
fi

combiner=()
case "$1" in
  no-combiner) ;;
  with-combiner) combiner=(-combiner ./events-aggregate) ;;
  *) echo "Unknown MapReduce mode: $1" >&2; exit 2 ;;
esac

exec mapred streaming \
  -D mapreduce.framework.name=local \
  -D mapreduce.job.reduces=1 \
  -files file:///usr/local/bin/events-mapper,file:///usr/local/bin/events-aggregate \
  -input "$2" -output "$3" \
  -mapper ./events-mapper -reducer ./events-aggregate \
  "${combiner[@]}"
