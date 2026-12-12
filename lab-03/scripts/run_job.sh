#!/usr/bin/env bash
set -euo pipefail

name=${1:?usage: run_job.sh <job-name> [--combiner]}
shift
use_combiner=${1:-}

STREAMING_JAR=$(ls /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-*.jar)
INPUT=/data/events.csv
MAPPER="python3 /opt/lab/jobs/mapper.py"
REDUCER="python3 /opt/lab/jobs/reducer.py"
COMBINER="python3 /opt/lab/jobs/reducer.py"
ARTIFACTS=${ARTIFACTS_DIR:-/artifacts}
mkdir -p "$ARTIFACTS"

out="/output-${name}"
args=(-input "$INPUT" -output "$out" -mapper "$MAPPER" -reducer "$REDUCER")
if [ -n "$use_combiner" ]; then
  args+=(-combiner "$COMBINER")
fi

echo "==============================================================="
echo "[job] running MapReduce job '${name}' (combiner: ${use_combiner:-no}) -> $out"
echo "==============================================================="

hdfs dfs -rm -r -f "$out" > /dev/null 2>&1 || true
LOG="$ARTIFACTS/${name}.log"
hadoop jar "$STREAMING_JAR" "${args[@]}" > "$LOG" 2>&1

counter() {
  value=$(grep "$1=" "$LOG" | tail -n1 | cut -d= -f2-) || true
  echo "${value:-n/a}"
}

echo "[job] counters (${name}):"
echo "  Map output records:           $(counter 'Map output records')"
echo "  Reduce input records:         $(counter 'Reduce input records')"
echo "  DataQuality/corrupted_lines:  $(counter 'corrupted_lines') (corrupted lines skipped by the mapper)"

RESULT="$ARTIFACTS/result-${name}.tsv"
hdfs dfs -cat "$out/part-00000" > "$RESULT"

echo "[job] result (${name}): events per type and sum(amount)"
printf '  %-12s %12s %16s\n' type events sum_amount
while IFS=$'\t,' read -r type count amount; do
  printf '  %-12s %12s %16s\n' "$type" "$count" "$amount"
done < "$RESULT"
