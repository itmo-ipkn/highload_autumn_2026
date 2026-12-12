#!/usr/bin/env bash
# Одноразовый init для части 1: генерация данных, загрузка в HDFS,
# fsck и два запуска Streaming-задачи (без combiner и с ним).
set -euo pipefail

log() { echo "[hw3-init] $*"; }

log "waiting for NameNode (RPC)..."
until hdfs dfsadmin -report >/dev/null 2>&1; do sleep 3; done

log "waiting for 3 DataNodes to register..."
for _ in $(seq 1 120); do
  live="$(hdfs dfsadmin -report 2>/dev/null | sed -n 's/Live datanodes (\([0-9]*\)):.*/\1/p' | head -n1)"
  [ "${live:-0}" = "3" ] && break
  sleep 5
done
[ "${live:-0}" = "3" ] || { log "not all datanodes are live"; exit 1; }

hdfs dfsadmin -safemode wait || true

log "creating HDFS directories..."
hdfs dfs -mkdir -p /data /mr

log "generating ${SIZE_MB:-250} MB CSV..."
python3 /opt/hw/datagen/generate_events.py /tmp/events.csv

log "uploading to HDFS..."
hdfs dfs -put -f /tmp/events.csv /data/events.csv
hdfs dfs -du -h /data/events.csv || true

log "fsck: blocks and replica locations -> /out/1_fsck_ok.txt"
hdfs fsck /data/events.csv -files -blocks -locations 2>&1 | tee /out/1_fsck_ok.txt

HADOOP_HOME="${HADOOP_HOME:-/opt/hadoop}"
STREAM_JAR="$(ls "$HADOOP_HOME"/share/hadoop/tools/lib/hadoop-streaming-*.jar 2>/dev/null | head -n1)"
[ -n "$STREAM_JAR" ] || { log "streaming jar not found under $HADOOP_HOME"; exit 1; }
log "streaming jar: $STREAM_JAR"

log "running MR job WITHOUT combiner..."
hdfs dfs -rm -r -f /mr/out_no_combiner >/dev/null 2>&1 || true
hadoop jar "$STREAM_JAR" \
  -D mapreduce.job.name=events-no-combiner \
  -D mapreduce.job.reduces=2 \
  -files /opt/hw/mr/mapper.py,/opt/hw/mr/reducer.py \
  -mapper "python3 mapper.py" \
  -reducer "python3 reducer.py" \
  -input /data/events.csv \
  -output /mr/out_no_combiner 2>&1 | tee /out/2_job_no_combiner.log

log "running MR job WITH combiner..."
hdfs dfs -rm -r -f /mr/out_combiner >/dev/null 2>&1 || true
hadoop jar "$STREAM_JAR" \
  -D mapreduce.job.name=events-combiner \
  -D mapreduce.job.reduces=2 \
  -files /opt/hw/mr/mapper.py,/opt/hw/mr/combiner.py,/opt/hw/mr/reducer.py \
  -mapper "python3 mapper.py" \
  -combiner "python3 combiner.py" \
  -reducer "python3 reducer.py" \
  -input /data/events.csv \
  -output /mr/out_combiner 2>&1 | tee /out/3_job_combiner.log

grep -E "Map (input|output) records|Combine (input|output) records|Reduce input records|hw3, bad_rows" \
  /out/2_job_no_combiner.log | tee /out/2_counters_no_combiner.txt || true
grep -E "Map (input|output) records|Combine (input|output) records|Reduce input records|hw3, bad_rows" \
  /out/3_job_combiner.log | tee /out/3_counters_combiner.txt || true

hdfs dfs -cat /mr/out_no_combiner/part-* | tee /out/2_result_no_combiner.txt
hdfs dfs -cat /mr/out_combiner/part-* | tee /out/3_result_combiner.txt

log "DONE. Artifacts are in ./out"
