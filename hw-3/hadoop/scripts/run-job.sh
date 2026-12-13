#!/usr/bin/env bash
# Задача Hadoop Streaming: число событий и сумма amount по type.
#   run-job.sh combiner|no-combiner [выходной каталог в HDFS]
# Лог задачи (со счётчиками) - в stdout и в /tmp/job-<режим>.log для report.py.
set -euo pipefail

MODE=${1:?combiner или no-combiner}
OUT=${2:-/out/events-by-type-$MODE}
INPUT=${INPUT:-/data/events/events.csv}
LOG=/tmp/job-$MODE.log

case "$MODE" in
  combiner) extra=(-combiner "python3 reducer.py") ;;
  no-combiner) extra=() ;;
  *) echo "режим: combiner или no-combiner" >&2; exit 2 ;;
esac

hdfs dfs -rm -r -f -skipTrash "$OUT" >/dev/null
start=$(date +%s)
# -D и -files - общие опции, они идут до опций streaming
mapred streaming \
  -D mapreduce.job.name="events-by-type ($MODE)" \
  -D mapreduce.job.reduces=1 \
  -files /opt/hw3/mapreduce/mapper.py,/opt/hw3/mapreduce/reducer.py \
  -input "$INPUT" \
  -output "$OUT" \
  -mapper "python3 mapper.py" \
  "${extra[@]}" \
  -reducer "python3 reducer.py --final" 2>&1 | tee "$LOG"
echo "elapsed_s=$(($(date +%s) - start))" | tee -a "$LOG"
echo "== $OUT"
hdfs dfs -cat "$OUT/part-*"
