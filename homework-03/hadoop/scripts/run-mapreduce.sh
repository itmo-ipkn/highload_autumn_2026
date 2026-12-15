#!/usr/bin/env bash
set -euo pipefail

STREAMING_JAR=/opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.3.6.jar
INPUT_FILE="${INPUT_FILE:-/data/events.csv}"

case "${USE_COMBINER:-1}" in
    0)
        MODE=no-combiner
        ;;
    1)
        MODE=with-combiner
        ;;
    *)
        echo "USE_COMBINER must be 0 or 1" >&2
        exit 2
        ;;
esac

RUN_SUFFIX="${RUN_SUFFIX:-$MODE}"
OUTPUT_DIR="/output/events-${RUN_SUFFIX}"
hdfs dfs -rm -r -f "$OUTPUT_DIR"

COMMAND=(
    hadoop jar "$STREAMING_JAR"
    -D "mapreduce.job.name=events-${RUN_SUFFIX}"
    -D mapreduce.framework.name=local
    -input "$INPUT_FILE"
    -output "$OUTPUT_DIR"
    -mapper "python /opt/hw3/mapper.py"
    -reducer "python /opt/hw3/reducer.py"
    -numReduceTasks 1
)
if [[ "${USE_COMBINER:-1}" == "1" ]]; then
    COMMAND+=(-combiner "python /opt/hw3/reducer.py")
fi

"${COMMAND[@]}" 2>&1 | sudo tee "/artifacts/mapreduce-${RUN_SUFFIX}.log"

hdfs dfs -cat "$OUTPUT_DIR/part-*" | sudo tee "/artifacts/result-${RUN_SUFFIX}.txt"
