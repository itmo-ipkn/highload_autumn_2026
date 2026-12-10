#!/usr/bin/env bash
set -euo pipefail
mode=${1:?usage: run.sh combiner|plain|degraded}
case "$mode" in
    combiner|degraded) combine=true ;;
    plain) combine=false ;;
    *) exit 2 ;;
esac
# A unique output directory makes reruns safe without deleting previous results.
output="/results/${mode}-$(date +%s)-${RANDOM}"
hadoop jar /opt/lab/events.jar Events /events/events.csv "$output" "$combine"
hdfs dfs -cat "$output/part-r-*" > /tmp/actual.tsv
diff -u /data/generated/expected.tsv /tmp/actual.tsv
cat /tmp/actual.tsv
echo 'VERIFY: aggregation matches the independent generator oracle'
