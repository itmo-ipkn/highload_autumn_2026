#!/usr/bin/env bash
# One-shot: run the job WITH and WITHOUT combiner and compare shuffle counters.
# FORCE=1 re-runs even if results already exist.
set -euo pipefail
JAR=/opt/jobs/eventstats.jar
IN=/data/events
mkdir -p /tmp/logs

for i in $(seq 1 60); do
  n=$(yarn node -list 2>/dev/null | sed -n 's/^Total Nodes:\([0-9]*\).*/\1/p')
  [ "${n:-0}" -ge 1 ] && break
  echo "waiting for NodeManager..."; sleep 2
done

run() {  # run <name> <flag>
  local name=$1 flag=$2
  if [ "${FORCE:-0}" != 1 ] && hdfs dfs -test -e "/out/$name/_SUCCESS"; then
    echo "/out/$name exists, skipping (FORCE=1 to re-run)"
  else
    echo "=== running job $name ($flag) ==="
    yarn jar "$JAR" "$flag" "$IN" "/out/$name" 2>&1 | tee "/tmp/logs/$name.log"
    hdfs dfs -mkdir -p /out/_logs
    hdfs dfs -put -f "/tmp/logs/$name.log" "/out/_logs/$name.log"
  fi
}

run with_combiner --combiner
run no_combiner --no-combiner

bash /opt/jobs/scripts/compare.sh
