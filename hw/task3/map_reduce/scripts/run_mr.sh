#!/bin/bash
# scripts/run_mr.sh — запуск настоящей MapReduce-задачи (Hadoop Streaming).
#
# Использование:
#   ./run_mr.sh <combiner|nocombiner> [input_path] [output_path]
#
# По умолчанию: input=/hdfs/data/events.csv, output=/hdfs/output_<mode>
#
# Запускается ВНУТРИ контейнера namenode (там есть hadoop и python3):
#   docker exec namenode bash /scripts/run_mr.sh combiner
set -euo pipefail

MODE="${1:?usage: run_mr.sh <combiner|nocombiner> [input] [output]}"
INPUT="${2:-/hdfs/data/events.csv}"
OUT="${3:-/hdfs/output_${MODE}}"

# Ограничиваем память JVM: в local mode все map-задачи идут в одном JVM,
# а на машине с небольшим объёмом RAM иначе приходит OOM killer.
export HADOOP_CLIENT_OPTS="${HADOOP_CLIENT_OPTS:--Xmx768m -XX:MaxMetaspaceSize=256m -XX:+UseSerialGC}"
# Меньше арен glibc у python-процессов mapper/reducer.
export MALLOC_ARENA_MAX=2

HADOOP_HOME="${HADOOP_HOME:-/opt/hadoop}"
JAR="$(ls "$HADOOP_HOME"/share/hadoop/tools/lib/hadoop-streaming-*.jar 2>/dev/null | head -1)"
if [ -z "$JAR" ]; then
    echo "ERROR: hadoop-streaming jar not found under $HADOOP_HOME" >&2
    exit 1
fi

echo "============================================================"
echo "Hadoop Streaming job"
echo "  jar:      $JAR"
echo "  mode:     $MODE"
echo "  input:    $INPUT"
echo "  output:   $OUT"
echo "============================================================"

# NameNode после рестарта может быть в safe mode — job не сможет создать output.
until hdfs dfsadmin -safemode get 2>/dev/null | grep -q "Safe mode is OFF"; do
    echo "  waiting for NameNode to leave safe mode..."
    sleep 2
done

# Чистим output, иначе job упадёт с "Output directory already exists"
hadoop fs -rm -r -f "$OUT" >/dev/null 2>&1 || true

COMBINER_ARGS=()
if [ "$MODE" = "combiner" ]; then
    COMBINER_ARGS=(-combiner "python3 reducer.py")
fi

hadoop jar "$JAR" \
    -D mapreduce.job.name="events-count-${MODE}" \
    -D mapreduce.job.reduces=1 \
    -D mapreduce.task.io.sort.mb=64 \
    -D mapreduce.map.sort.spill.percent=0.8 \
    -D mapreduce.local.map.tasks.maximum=1 \
    -files /scripts/mapper.py,/scripts/reducer.py \
    -mapper "python3 mapper.py" \
    -reducer "python3 reducer.py" \
    ${COMBINER_ARGS[@]+"${COMBINER_ARGS[@]}"} \
    -input "$INPUT" \
    -output "$OUT"

echo
echo "=== RESULT: $OUT ==="
hadoop fs -cat "$OUT/part-*"
