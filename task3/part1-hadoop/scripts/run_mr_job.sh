#!/usr/bin/env bash
# Запуск MR-задачи. Использование:
#   ./run_mr_job.sh <with|without>   — с combiner или без
# Результаты пишутся в /jobs/out/<suffix>-<timestamp>
set -euo pipefail

MODE="${1:-with}"
case "$MODE" in
  with)    COMB="true";  SUFFIX="with-combiner" ;;
  without) COMB="false"; SUFFIX="without-combiner" ;;
  *) echo "usage: $0 <with|without>"; exit 1 ;;
esac

LOCAL_JAR="/opt/jobs/events-mr-job.jar"
JAR_HDFS="/jobs/jars/events-mr-job.jar"
OUT="/jobs/out/events-${SUFFIX}-$(date +%s)"

# Ждём, пока mr-build закончит сборку и положит jar в общий volume
for i in $(seq 1 120); do
  [ -f "$LOCAL_JAR" ] && break
  echo "waiting for $LOCAL_JAR ..."
  sleep 5
done
test -f "$LOCAL_JAR" || { echo "jar not found: $LOCAL_JAR"; exit 1; }
ls -la "$LOCAL_JAR"

# Дублируем jar в HDFS (полезно для кластерного режима и истории)
hdfs dfs -put -f "$LOCAL_JAR" "$JAR_HDFS" 2>/dev/null || true
hdfs dfs -rm -r -f "$OUT" 2>/dev/null || true

echo "=== Running job with combiner=$COMB output=$OUT ==="
# Main-Class задан в манифесте jar, поэтому имя класса не передаём
yarn jar "$LOCAL_JAR" \
  -Djob.enable.combiner=$COMB \
  /data/events/events.csv "$OUT"

echo "=== Job result (aggregated by type) ==="
hdfs dfs -cat "$OUT/part-r-00000" "$OUT/part-r-00001" 2>/dev/null || hdfs dfs -cat "$OUT/part-*"
echo "JOB_DONE output=$OUT"
