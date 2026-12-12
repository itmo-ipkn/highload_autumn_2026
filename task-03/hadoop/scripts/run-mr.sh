#!/bin/bash
set -e

export HADOOP_HOME="${HADOOP_HOME:-/opt/hadoop}"
export HADOOP_CONF_DIR="${HADOOP_CONF_DIR:-/opt/hadoop/etc/hadoop}"
export PATH="${HADOOP_HOME}/bin:${PATH}"
export HADOOP_USER_NAME=hadoop
STREAMING_JAR=$(ls "${HADOOP_HOME}"/share/hadoop/tools/lib/hadoop-streaming-*.jar 2>/dev/null | head -1)

hdfs dfs -rm -r -f "${OUTPUT}" || true

ARGS=(
  -D mapreduce.framework.name=local
  -D stream.num.map.output.key.fields=1
  -D mapreduce.job.reduces=1
  -files /mr/mapper.py,/mr/reducer.py
  -mapper "python3 /mr/mapper.py"
  -reducer "python3 /mr/reducer.py"
)
[[ "${USE_COMBINER}" == "1" ]] && ARGS+=(-combiner "python3 /mr/reducer.py")
ARGS+=(
  -input "${INPUT}"
  -output "${OUTPUT}"
  -cmdenv PYTHONIOENCODING=UTF-8
)

hadoop jar "${STREAMING_JAR}" "${ARGS[@]}"

hdfs dfs -cat "${OUTPUT}/part-*"
