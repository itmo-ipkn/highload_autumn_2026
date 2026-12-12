#!/usr/bin/env bash
# Запуск MapReduce-задачи через Hadoop Streaming.
#
#   WITH_COMBINER=0  — сравнение «как есть»
#   WITH_COMBINER=1  — с combiner (тот же agg.py, но на стороне map)
#
# Логи складываются в volume /logs, чтобы потом можно было вернуться к цифрам.
set -euo pipefail

WITH_COMBINER="${WITH_COMBINER:-0}"
INPUT="${INPUT:-/data/events.csv}"
NUM_REDUCERS="${NUM_REDUCERS:-1}"

bash /scripts/wait_for_hdfs.sh

if ! hdfs dfs -test -e "$INPUT"; then
  echo "[mr] в HDFS нет $INPUT — сначала отработай сервис uploader" >&2
  exit 1
fi

STAMP="$(date +%Y%m%d-%H%M%S)"
NAME="combiner${WITH_COMBINER}"
OUT="/out/mr-${STAMP}-${NAME}"
LOG="/logs/mr-${STAMP}-${NAME}.log"

ARGS=(
  -D "mapreduce.job.reduces=${NUM_REDUCERS}"
  -D "mapreduce.job.name=hw3-events-${NAME}"
  -files /jobs/mapper.py,/jobs/agg.py
  -mapper "python3 mapper.py"
  -reducer "python3 agg.py"
  -input "$INPUT"
  -output "$OUT"
)

if [ "$WITH_COMBINER" = "1" ]; then
  ARGS+=(-combiner "python3 agg.py")
fi

echo "=== mapreduce: combiner=${WITH_COMBINER}, input=${INPUT}, output=${OUT} ==="
# tee — чтобы и видеть прогресс, и сохранить лог; pipefail вернёт код job'а
mapred streaming "${ARGS[@]}" 2>&1 | tee "$LOG"

echo
echo "=== счётчики ==="
grep -E "Map input records|Map output records|Combine input records|Combine output records|Reduce input records|Reduce input groups|Reduce shuffle bytes|Reduce output records" "$LOG" \
  | sed 's/^[[:space:]]*//' || echo "(счётчики не найдены в логе — смотри $LOG)"

echo
echo "=== результат: ${OUT} ==="
hdfs dfs -cat "${OUT}/part-*" | awk -F'\t' '{
  printf "%-14s %12s   %d.%02d\n", $1, $2, int($3 / 100), $3 % 100
}'

echo
echo "[mr] лог: ${LOG}"
