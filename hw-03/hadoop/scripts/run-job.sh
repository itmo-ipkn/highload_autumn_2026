#!/bin/bash
# Запуск MapReduce-задачи: run-job.sh combiner | nocombiner
set -euo pipefail

MODE=${1:-combiner}
case "$MODE" in
  combiner)   USE_COMBINER=true ;;
  nocombiner) USE_COMBINER=false ;;
  *) echo "usage: run-job.sh combiner|nocombiner" >&2; exit 2 ;;
esac

INPUT=/data/events/events.csv
OUTPUT=/results/$MODE

# Каталог результата не должен существовать: иначе задача откажется стартовать.
hdfs dfs -rm -r -f -skipTrash "$OUTPUT" >/dev/null

hadoop jar /opt/job/eventstats.jar EventStats -D eventstats.combiner=$USE_COMBINER "$INPUT" "$OUTPUT"

echo
echo "=== $OUTPUT/part-r-00000: type, count, sum(amount) ==="
hdfs dfs -cat "$OUTPUT/part-r-00000"
