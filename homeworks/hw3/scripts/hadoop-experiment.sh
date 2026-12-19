#!/usr/bin/env bash
set -euo pipefail
mode=${1:?mini, full or storage}
[[ $mode == mini || $mode == full || $mode == storage ]] || exit 2
cd "$(dirname "$0")/.."
source scripts/hadoop-checks.sh
dc=(docker compose -f compose.hadoop.yaml)
nn() { "${dc[@]}" exec -T namenode "$@"; }
out=$(mktemp -d "evidence/hadoop/$mode-$(date -u +%Y%m%dT%H%M%SZ)-XXXXXX")
run=/hw3/runs/${out##*/}
echo "Evidence: $out; HDFS: $run"
nn hdfs dfs -mkdir -p "$run"
input=/hw3/input/events.csv
if [[ $mode == storage ]]; then
  # Independent HDFS preflight: this fixture is NOT the events generator dataset.
  input=$run/storage.csv
  python3 - <<'PY' | nn hdfs dfs -put - "$input"
import sys
row = b'1,1,view,2026-01-01T00:00:00Z,0.00\n'
batch = row * 32768
for _ in range((224 * 1024**2 + len(batch)-1) // len(batch)):
    sys.stdout.buffer.write(batch)
PY
elif [[ $mode == mini ]]; then
  input=$run/mini.csv
  printf '%s\n' '1,1,view,2026-01-01T00:00:00Z,1.25' broken '2,1,view,2026-01-01T00:00:01Z,2.50' | nn hdfs dfs -put - "$input"
  echo 'rows=3 valid=2 bad=1' > "$out/metadata"
else
  nn hdfs dfs -cat /hw3/input/metadata > "$out/metadata"
fi
if [[ $mode != storage ]]; then
  read -r meta < "$out/metadata"
  [[ $meta =~ ^rows=([0-9]+)\ valid=([0-9]+)\ bad=([0-9]+)$ ]]
  rows=${BASH_REMATCH[1]} valid=${BASH_REMATCH[2]} bad=${BASH_REMATCH[3]}
  ((rows == valid + bad))
fi
state() {
  local name=$1 replicas=$2 end=$((SECONDS+180)) report="$out/$1-report.txt" fsck="$out/$1-fsck.txt"
  until nn hdfs dfsadmin -report > "$report" && grep -q "^Live datanodes ($replicas):" "$report" &&
    nn hdfs fsck "$input" -files -blocks -locations > "$fsck" &&
    check_fsck "$replicas" "$fsck"; do
      (( SECONDS < end )) || { echo "Timed out waiting for $name" >&2; return 1; }; sleep 2
  done
}
counter() { awk -F= -v key="$2" '$1 ~ "^[[:space:]]*" key "$" {value=$2; found=1} END {if(!found) exit 1; print value}' "$1"; }
job() {
  local label=$1 log="$out/$1.log" mapped reduced ci co rejected
  if ! "${dc[@]}" run --rm -T --no-deps hadoop-init job "$input" "$run/$label" "${2:-}" > "$log" 2>&1; then cat "$log" >&2; return 1; fi
  nn hdfs dfs -cat "$run/$label/part-*" > "$out/$label.tsv"
  mapped=$(counter "$log" 'Map output records'); reduced=$(counter "$log" 'Reduce input records')
  ci=$(counter "$log" 'Combine input records'); co=$(counter "$log" 'Combine output records')
  rejected=$(counter "$log" "${HADOOP_BAD_COUNTER:-BadRows}")
  printf '%s\t%s\t%s\t%s\t%s\t%s\n' "$label" "$mapped" "$ci" "$co" "$reduced" "$rejected" >> "$out/counters.tsv"
  [[ $mapped == "$valid" && $rejected == "$bad" ]]
  if [[ $label == without-combiner ]]; then [[ $reduced == "$valid" ]]; else
      diff -u "$out/without-combiner.tsv" "$out/$label.tsv"
      if [[ $mode == full && $label == with-combiner ]]; then
        check_combiner "$ci" "$co" "$reduced" "$mapped"
      fi
    fi
}
state before 3
if [[ $mode != storage ]]; then
  printf 'job\tmap output\tcombine input\tcombine output\treduce input\tbad rows\n' > "$out/counters.tsv"
  job without-combiner
  if [[ $mode == mini ]]; then
    awk 'NF!=3 || $1!="view" || $2!=2 || $3!=375 {exit 1} END {if(NR!=1) exit 1}' "$out/without-combiner.tsv"
  fi
  job with-combiner combine
  if [[ $mode == mini ]]; then cat "$out/counters.tsv"; exit; fi
fi
# shellcheck disable=SC2016 # positional argument belongs to the container shell
checksum() { nn bash -o pipefail -c 'hdfs dfs -cat "$1" | sha256sum' _ "$input"; }
checksum > "$out/before.sha256"
trap '"${dc[@]}" start datanode3' EXIT
trap 'exit 130' INT TERM
"${dc[@]}" stop datanode3
state down 2
checksum > "$out/down.sha256"
diff -u "$out/before.sha256" "$out/down.sha256"
if [[ $mode != storage ]]; then job one-node-down combine; fi
"${dc[@]}" start datanode3
trap - EXIT INT TERM
state restored 3
{
  printf 'state\tlive nodes\tvalidated blocks\tunder-replicated\tmissing\n'
  for s in before down restored; do
    live=$(sed -n 's/^Live datanodes (\([0-9]*\)):/\1/p' "$out/$s-report.txt")
    awk -v s="$s" -v l="$live" '/Total blocks \(validated\):/{n=$4} /Under-replicated blocks:/{u=$3} /Missing blocks:/{print s "\t" l "\t" n "\t" u "\t" $3}' "$out/$s-fsck.txt"
  done
  printf '\nSHA-256 before = down: '; cat "$out/down.sha256"
  if [[ $mode == storage ]]; then echo 'Storage-only probe; Streaming NOT run'; else echo 'Reducer output and bad-row counter: MATCH'; fi
} | tee "$out/recovery.txt"
