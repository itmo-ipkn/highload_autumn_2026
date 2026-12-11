#!/usr/bin/env bash
# Part 1 — HDFS: NameNode + 3 DataNodes, replication 3, 32 MB blocks, streaming
# job with a custom counter, combiner comparison, DataNode outage.
#
# Run:  bash scripts/part1.sh > screenshots/raw/part1.txt
# The three blocks below are the three screenshots required for part 1.
set -uo pipefail
cd "$(dirname "$0")/.."

# Git Bash (MSYS) rewrites arguments that look like Unix paths before they reach an
# external program, which turns `OUTPUT=/output/no_combiner` into a Windows path.
# The demo scripts below pass HDFS paths, so the converter is disabled.
export MSYS_NO_PATHCONV=1

CAPTURED=""

run() {
  local cmd="$1"
  echo "\$ docker compose exec -T client bash -c \"$cmd\""
  CAPTURED=$(docker compose exec -T client bash -c "$cmd" 2>&1)
  echo "$CAPTURED"
  echo
}

counter() {
  # $1 = captured job output, $2 = counter name (without the trailing '=N').
  # Streaming prints them either as "Map output records=N" or "INFO: <name>=N",
  # so the anchor is intentionally relaxed.
  echo "$1" | grep -E "$2=" | head -1
}

value() {
  local line
  line=$(counter "$1" "$2")
  if [ -z "$line" ]; then
    echo "n/a"
  else
    echo "${line#*=}"
  fi
}

echo '### SCREENSHOT 1 — cluster, block size, replication factor and the block locations'
run 'hdfs getconf -confKey fs.defaultFS; hdfs getconf -confKey dfs.replication; hdfs getconf -confKey dfs.blocksize'
run 'hdfs dfsadmin -report'
run 'hdfs fsck /data/events.csv -files -blocks -locations'

echo
echo '### SCREENSHOT 2 — the same job twice: without combiner vs with combiner'
run 'OUTPUT=/output/no_combiner COMBINER=off NAME=no_combiner bash /opt/stream/job.sh'
NO_COMBINER="$CAPTURED"
run 'OUTPUT=/output/with_combiner COMBINER=on NAME=with_combiner bash /opt/stream/job.sh'
WITH_COMBINER="$CAPTURED"

echo 'Counters taken from the two jobs above:'
printf '%-34s %14s %14s %14s\n' 'job' 'Map output' 'Combine output' 'Reduce input'
printf '%-34s %14s %14s %14s\n' 'no combiner' \
  "$(value "$NO_COMBINER" 'Map output records')" \
  "$(value "$NO_COMBINER" 'Combine output records')" \
  "$(value "$NO_COMBINER" 'Reduce input records')"
printf '%-34s %14s %14s %14s\n' 'with combiner' \
  "$(value "$WITH_COMBINER" 'Map output records')" \
  "$(value "$WITH_COMBINER" 'Combine output records')" \
  "$(value "$WITH_COMBINER" 'Reduce input records')"
echo
echo 'Custom counters (DataQuality group), same data, malformed rows skipped:'
# The counter block is printed with tab-indented group names, so the group header
# itself is not anchored at the start of the line.
echo "$NO_COMBINER" | grep -E 'DataQuality|BadRecords|GoodRecords|CombinerEmittedKeys|ReducerOutputRecords'
echo "$WITH_COMBINER" | grep -E 'DataQuality|BadRecords|GoodRecords|CombinerEmittedKeys|ReducerOutputRecords'

echo
echo '### SCREENSHOT 3 — one DataNode stops: UNDER_REPLICATED, reads and the job still work, recovery'
echo '$ docker compose stop datanode3'
docker compose stop datanode3

# The NameNode declares a DataNode dead after 2 * dfs.namenode.heartbeat.recheck-interval
# (30 s here), then the surviving block reports make the replicas under-replicated.
# Poll until fsck actually shows blocks with 2 live replicas instead of guessing a wait.
echo 'polling until the NameNode declares datanode3 dead (recheck interval 30 s)'
t0=$SECONDS
for i in $(seq 1 60); do
  if docker compose exec -T client bash -c "hdfs fsck /data/events.csv -files -blocks 2>&1" |
     grep -q 'Live_repl=2'; then
    break
  fi
  sleep 5
done
echo "datanode3 declared dead after $((SECONDS - t0)) s"
echo
run 'hdfs dfsadmin -report | grep -E "Live datanodes|Under replicated|Missing replicas|Blocks queued for replication"'
run 'hdfs fsck /data/events.csv -files -blocks | head -20'
run 'hdfs dfs -cat /data/events.csv 2>/dev/null | head -3'
run 'OUTPUT=/output/outage COMBINER=on NAME=outage bash /opt/stream/job.sh'

echo '$ docker compose start datanode3'
docker compose start datanode3

# Re-replication: the NameNode creates replication jobs once the node reports again.
echo 'polling until every block has 3 live replicas again'
t0=$SECONDS
for i in $(seq 1 60); do
  if docker compose exec -T client bash -c "hdfs fsck /data/events.csv -files -blocks 2>&1" |
     grep -q 'Live_repl=3'; then
    break
  fi
  sleep 5
done
echo "all replicas back after $((SECONDS - t0)) s"
echo
run 'hdfs dfsadmin -report | grep -E "Live datanodes|Under replicated|Missing replicas|Blocks queued for replication"'
run 'hdfs fsck /data/events.csv -files -blocks | head -20'
