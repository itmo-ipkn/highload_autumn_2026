#!/usr/bin/env bash
# Experiment: stop one DataNode, watch fsck / reads / a MapReduce job, then bring it back.
# Run from the hadoop/ directory on the host:  bash scripts/datanode-failure.sh [datanode-3]
# Output of each step is also saved to ../docs/logs/dn-*.txt
set -uo pipefail
DN=${1:-datanode-3}
F=/data/events/events.csv
LOG=../docs/logs; mkdir -p "$LOG"
nn() { docker compose exec -T namenode "$@"; }
live() { nn hdfs dfsadmin -report -live 2>/dev/null | sed -n 's/^Live datanodes (\([0-9]*\)).*/\1/p'; }
fsck_summary() {
  nn hdfs fsck "$1" 2>/dev/null | grep -E 'Total blocks|Minimally replicated|Under-replicated blocks|Average block replication|Missing replicas|Missing blocks|Corrupt blocks|Number of data-nodes|is HEALTHY|is CORRUPT'
}
step() { echo; echo "##### $*"; }
# Optional, for screenshots: MARK_DIR=<dir> touches <dir>/block-N after each block and pauses,
# CLEAR=1 clears the screen before blocks 2 and 3. Long fsck lines are shortened on screen
# (DatanodeInfoWithStorage[172.30.0.1N:9866,DS-...,DISK] -> datanode-N); the log files keep them as is.
mark() { if [ -n "${MARK_DIR:-}" ]; then touch "$MARK_DIR/block-$1"; sleep "${MARK_PAUSE:-6}"; fi; }
cls() { if [ "${CLEAR:-0}" = 1 ]; then clear; fi; }
short() { sed -uE 's/DatanodeInfoWithStorage\[172\.30\.0\.1([0-9]):9866,DS-[0-9a-f-]+,DISK\]/datanode-\1/g; s/BP-[0-9.-]+://g'; }

{
step "[0] before: live datanodes = $(live)"
fsck_summary /
} 2>&1 | tee "$LOG/dn-0-before.txt" | short

{
step "[1] docker compose stop $DN   ($(date +%T))"
docker compose stop "$DN" 2>/dev/null
echo "waiting for the NameNode to declare it dead (2*recheck 15s + 10*heartbeat 3s = ~60s)..."
for i in $(seq 1 60); do n=$(live); [ "$n" = 2 ] && break; sleep 3; done
echo "live datanodes = $(live)   ($(date +%T))"
nn hdfs dfsadmin -report -dead | grep -E '^(Name|Hostname|Last contact|Dead datanodes)'
step "[2] fsck after the DataNode is dead"
fsck_summary /
nn hdfs fsck $F -files -blocks -locations 2>/dev/null | grep -E '^[0-9]+\. ' | head -3
} 2>&1 | tee "$LOG/dn-1-stopped.txt" | short
mark 1; cls

{
step "[3] reading the file with one DataNode down"
start=$(date +%s%N)
lines=$(nn bash -c "hdfs dfs -cat $F | wc -l")
echo "hdfs dfs -cat $F | wc -l  ->  $lines lines in $(( ($(date +%s%N) - start) / 1000000 )) ms"
nn hdfs dfs -checksum $F
step "[4] MapReduce job with one DataNode down"
echo "live datanodes before the job = $(live)"
# --no-deps: otherwise compose would start the stopped DataNode as a dependency
docker compose run --rm --no-deps -T mapreduce bash -c 2>/dev/null \
  "yarn jar /opt/jobs/eventstats.jar --combiner /data/events /out/during_failure 2>&1 | grep -E 'completed successfully|failed|Map output records|Reduce input records|Data-local|Rack-local|Launched map'; hdfs dfs -cat /out/during_failure/part-r-00000"
echo "live datanodes after the job = $(live)"
echo "replication of the new output file (only 2 live DataNodes):"
nn hdfs fsck /out/during_failure -files -blocks 2>/dev/null | grep -E 'part-r|Under replicated|Under-replicated blocks'
} 2>&1 | tee "$LOG/dn-2-read-and-job.txt" | short
mark 2; cls

{
step "[5] docker compose start $DN   ($(date +%T))"
docker compose start "$DN" 2>/dev/null
for i in $(seq 1 60); do
  n=$(live); u=$(nn hdfs fsck / 2>/dev/null | sed -n 's/^ Under-replicated blocks:\s*\([0-9]*\).*/\1/p')
  echo "  $(date +%T)  live=$n  under-replicated=$u"
  [ "$n" = 3 ] && [ "$u" = 0 ] && break
  sleep 3
done
step "[6] fsck after the DataNode is back"
fsck_summary /
nn hdfs fsck /out/during_failure -files -blocks -locations 2>/dev/null | grep -E '^[0-9]+\. '
} 2>&1 | tee "$LOG/dn-3-restored.txt" | short
mark 3
