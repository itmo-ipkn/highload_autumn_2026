#!/bin/bash

set -euo pipefail

MODE="${1:-without-combiner}"

EXTRA_ARGS=()

case "$MODE" in
    with-combiner|failure-test)
        EXTRA_ARGS=(-combiner "python3 /app/reducer.py")
        ;;
    without-combiner)
        ;;
    *)
        echo "Unknown mode: $MODE" >&2
        exit 1
        ;;
esac

OUTPUT="/output/$MODE"

if hdfs dfs -test -e "$OUTPUT"; then
    hdfs dfs -rm -r "$OUTPUT"
fi

echo "Running MapReduce: $MODE"

hadoop jar /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.4.3.jar \
    -D mapreduce.framework.name=local \
    -D mapreduce.job.name="events-$MODE" \
    -D mapreduce.job.reduces=1 \
    -D mapreduce.task.io.sort.mb=64 \
    -input /input/events.csv \
    -output "$OUTPUT" \
    -mapper "python3 /app/mapper.py" \
    -reducer "python3 /app/reducer.py" \
    "${EXTRA_ARGS[@]}"

echo "Results:"
echo -e "event_type\tcount\tamount"

hdfs dfs -cat "$OUTPUT/part-*" | \
    python3 -c '
import sys
from decimal import Decimal

for line in sys.stdin:
    event_type, count, cents = line.strip().split("\t")
    print(f"{event_type}\t{count}\t{Decimal(cents) / 100:.2f}")
'