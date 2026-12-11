#!/usr/bin/env bash
set -euo pipefail
export LC_ALL=C

if [[ $# -ne 1 ]]; then
  echo 'Usage: hadoop-experiments.sh COMPOSE_PROJECT' >&2
  exit 2
fi

root=$(cd "$(dirname "$0")/.." && pwd)
project=$1
input=/hw3/input/events.csv
mkdir -p "$root/logs/hadoop"
reports=$(mktemp -d "$root/logs/hadoop/run.XXXXXXXX")
output="/hw3/output/${reports##*/}"
restore_node=0

compose() { "$root/scripts/compose.sh" -p "$project" "$@"; }
hdfs() { compose exec -T namenode hdfs "$@"; }
fail() { printf '%s\n' "$*" >&2; exit 1; }

cleanup() {
  if (( restore_node )); then
    compose start datanode3 || true
  fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

counter() {
  awk -F= -v name="$2" '
    { sub(/^[[:space:]]+/, "", $1) }
    $1 == name { value = $2 }
    END { if (value !~ /^[0-9]+$/) exit 1; print value }
  ' "$reports/$1.log"
}

run_job() {
  local name=$1 mode=$2 source=$3
  printf 'Hadoop Streaming: %s (%s)\n' "$name" "$mode"
  if ! compose --profile tools run --rm -T hadoop-client \
      events-mapreduce "$mode" "$source" "$output/$name" > "$reports/$name.log" 2>&1; then
    tail -n 50 "$reports/$name.log" >&2
    fail "Job failed: $reports/$name.log"
  fi
  hdfs dfs -test -f "$output/$name/_SUCCESS"
  hdfs dfs -cat "$output/$name/part-*" | sort > "$reports/$name.tsv"
}

live_nodes() {
  awk '/^Live datanodes \(/ { sub(/^.*\(/, ""); sub(/\):.*$/, ""); print; exit }'
}

fsck_metric() {
  awk -F: -v name="$2" '
    { sub(/^[[:space:]]+/, "", $1) }
    $1 == name { split($2, fields, " "); print fields[1]; exit }
  ' "$reports/$1.fsck"
}

snapshot() {
  hdfs dfsadmin -report > "$reports/$1.report" &&
    hdfs fsck "$input" -files -blocks -locations > "$reports/$1.fsck" 2>&1
}

replicas_match() {
  awk -v expected="$2" -v blocks="$blocks" '
    /Live_repl=/ { line = $0; sub(/^.*Live_repl=/, "", line); seen++; if (line + 0 != expected) bad++ }
    END { exit !(seen == blocks && bad == 0) }
  ' "$reports/$1.fsck"
}

wait_for_state() {
  local phase=$1 expected_live=$2 expected_under=$3 deadline=$((SECONDS + 180))
  while (( SECONDS < deadline )); do
    if snapshot "$phase" && [[ $(live_nodes < "$reports/$phase.report") == "$expected_live" &&
      $(fsck_metric "$phase" 'Under-replicated blocks') == "$expected_under" &&
      $(fsck_metric "$phase" 'Missing blocks') == 0 ]] && replicas_match "$phase" "$expected_live"; then
      return
    fi
    sleep 3
  done
  fail "Expected HDFS state not reached: $phase. See $reports/$phase.report and $reports/$phase.fsck"
}

sha256() {
  if command -v sha256sum > /dev/null; then
    sha256sum
  else
    shasum -a 256
  fi
}

printf 'Reports: %s\nHDFS outputs: %s\n' "$reports" "$output"
file_stats=$(hdfs dfs -stat '%b %o %r' "$input")
read -r bytes block_size replication <<< "$file_stats"
blocks=$(((bytes + block_size - 1) / block_size))
[[ $replication == 3 ]] || fail 'Expected an input replication factor of 3.'
wait_for_state before 3 0
{
  hdfs dfs -ls "$input"
  printf 'Bytes: %s | Block size: %s | Expected blocks: %s\n' "$bytes" "$block_size" "$blocks"
  awk '
    /Live_repl=/ && shown++ < 4 {
      gsub(/DatanodeInfoWithStorage\[/, "")
      gsub(/,DS-[^],]*,DISK\]/, "")
      print
    }
    /^[[:space:]]*(Total blocks \(validated\)|Average block replication|Under-replicated blocks|Missing blocks):/ {
      if (!seen[$1 " " $2 " " $3]++) print
    }
  ' "$reports/before.fsck"
} | tee "$reports/01-fsck.txt"

hdfs dfs -mkdir -p "$output"
hdfs dfs -put - "$output/sample.csv" < "$root/hadoop/streaming/sample.txt"
printf 'purchase\t2\t1484\nrefund\t1\t-75\nview\t1\t0\n' > "$reports/small-expected.tsv"
run_job small-no no-combiner "$output/sample.csv"
run_job small-with with-combiner "$output/sample.csv"
for name in small-no small-with; do
  diff -u "$reports/small-expected.tsv" "$reports/$name.tsv"
  [[ $(counter "$name" BadRows) == 1 && $(counter "$name" 'Map output records') == 4 ]] ||
    fail "Wrong counters for $name"
done

counts=$(hdfs dfs -cat "$input" | awk -F, '$5 == "invalid" { bad++; next } { valid++ } END { print valid, bad }')
read -r valid_rows bad_rows <<< "$counts"
[[ $bad_rows == 100 ]] || fail 'Expected exactly 100 injected bad rows.'
run_job no-combiner no-combiner "$input"
run_job with-combiner with-combiner "$input"
diff -u "$reports/no-combiner.tsv" "$reports/with-combiner.tsv"
aggregated_rows=$(awk -F '\t' '{ sum += $2 } END { printf "%.0f\n", sum }' "$reports/no-combiner.tsv")
map_no=$(counter no-combiner 'Map output records')
map_with=$(counter with-combiner 'Map output records')
reduce_no=$(counter no-combiner 'Reduce input records')
reduce_with=$(counter with-combiner 'Reduce input records')
bad_no=$(counter no-combiner BadRows)
bad_with=$(counter with-combiner BadRows)
[[ $valid_rows == "$map_no" && $map_no == "$map_with" && $map_no == "$aggregated_rows" &&
  $bad_no == "$bad_rows" && $bad_with == "$bad_rows" ]] || fail 'Job counters differ from the input or aggregates.'
(( reduce_with > 0 && reduce_with < reduce_no )) || fail 'Combiner did not reduce the reducer input.'
{
  printf '%-24s %14s %14s\n' Counter no-combiner with-combiner
  printf '%-24s %14s %14s\n' 'Map output records' "$map_no" "$map_with" \
    'Reduce input records' "$reduce_no" "$reduce_with" BadRows "$bad_no" "$bad_with"
  awk -v before="$reduce_no" -v after="$reduce_with" 'BEGIN { printf "Reduce input reduction: %.2fx\n", before / after }'
  printf 'Aggregates match | Valid input rows: %s | Sum of counts: %s\n' "$valid_rows" "$aggregated_rows"
  printf 'type\tcount\tamount_cents\n'
  cat "$reports/with-combiner.tsv"
} | tee "$reports/02-combiner.txt"

hdfs dfs -cat "$input" | sha256 | awk '{print $1}' > "$reports/before.sha256"
restore_node=1
compose stop datanode3
wait_for_state stopped 2 "$blocks"
hdfs dfs -cat "$input" | sha256 | awk '{print $1}' > "$reports/stopped.sha256"
diff -u "$reports/before.sha256" "$reports/stopped.sha256"
run_job after-datanode-stop with-combiner "$input"
diff -u "$reports/with-combiner.tsv" "$reports/after-datanode-stop.tsv"
compose start datanode3
restore_node=0
wait_for_state restored 3 0

{
  printf '%-12s %10s %12s %16s %10s\n' State Live-nodes Replicas Under-replicated Missing
  for phase in before stopped restored; do
    printf '%-12s %10s %12s %16s %10s\n' "$phase" "$(live_nodes < "$reports/$phase.report")" \
      "$(fsck_metric "$phase" 'Average block replication')" \
      "$(fsck_metric "$phase" 'Under-replicated blocks')" "$(fsck_metric "$phase" 'Missing blocks')"
  done
  printf 'SHA-256 before:  %s\nSHA-256 stopped: %s\n' "$(cat "$reports/before.sha256")" "$(cat "$reports/stopped.sha256")"
  printf 'Read succeeded | MapReduce succeeded with 2 nodes | Aggregates match\n'
} | tee "$reports/03-datanode-failure.txt"
