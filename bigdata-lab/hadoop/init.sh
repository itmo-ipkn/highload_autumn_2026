#!/bin/sh
set -eu

readonly INPUT_DIR=/input
readonly INPUT_FILE="$INPUT_DIR/events.csv"
readonly LOCAL_FILE=/tmp/events.csv
readonly WAIT_TIMEOUT_SECONDS=180

timeout "$WAIT_TIMEOUT_SECONDS" hdfs dfsadmin -safemode wait

if hdfs dfs -test -e "$INPUT_FILE"; then
    echo "$INPUT_FILE already exists"
else
    /opt/generator/bin/bigdata-lab "$LOCAL_FILE"
    hdfs dfs -mkdir -p "$INPUT_DIR"
    hdfs dfs -put "$LOCAL_FILE" "$INPUT_FILE"
fi

timeout "$WAIT_TIMEOUT_SECONDS" hdfs dfs -setrep -w 3 "$INPUT_FILE"
hdfs dfs -stat 'size=%b block_size=%o replication=%r' "$INPUT_FILE"
