#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
source scripts/hadoop-checks.sh
root=$(mktemp -d); export root
trap 'rm -rf "$root"' EXIT
reject() {
  local message=$1; shift
  if "$@" 2>"$root/error"; then echo "unexpected success: $*" >&2; exit 1; fi
  grep -F "$message" "$root/error" >/dev/null
}

# Readiness must not accept either condition on its own, or trust output from a failed RPC.
hdfs() {
  case "$*" in
    'dfsadmin -safemode get') echo "Safe mode is ${mode:-OFF}";;
    'dfsadmin -report') echo "Live datanodes (${nodes:-3}):"; return "${report_status:-0}";;
    *) return 2;;
  esac
}
export -f hdfs
ready() { bash scripts/hadoop-ready.sh; }
ready
mode=ON reject 'Safe mode is ON' ready
nodes=2 reject 'Live datanodes (2):' ready
if report_status=1 ready; then echo 'accepted failed report' >&2; exit 1; fi

# Exercise the real init control flow against an isolated filesystem.
hdfs() {
  if [[ $1 == dfsadmin ]]; then
    case $2 in -report) echo 'Live datanodes (3):';; -safemode) echo OFF;; esac
    return
  fi
  shift
  case $1 in -mkdir|-put|-mv|-rm) echo "$*" >>"$root/writes";; esac
  case $1 in
    -test) test "$2" "$root$3";;
    -mkdir) mkdir "$root${*: -1}" 2>/dev/null || [[ $2 == -p && -d $root$3 ]];;
    -put) if [[ $2 == - ]]; then command cat >"$root$3"; else cp "$2" "$root$3"; fi;;
    -stat) echo "${mock_bytes:-209715200}";;
    -mv) mv "$root$2" "$root$3";;
    -rm) [[ $5 == /hw3/staging-* ]] && rm -rf "$root$5";;
    -cat) command cat "$root$2";;
    *) return 2;;
  esac
}
events() {
  echo row
  if [[ ${fail_generate:-} == yes ]]; then echo 'generator stopped mid-stream' >&2; return 9; fi
  printf '%s' "${mock_metadata-rows=10 valid=9 bad=1$'\n'}" >&2
}
cat() { if [[ ${1:-} == /proc/sys/kernel/random/uuid ]]; then echo "test-$$"; else command cat "$@"; fi; }
export -f hdfs events cat
init() { bash scripts/hadoop-client.sh init; }
mkdir -p "$root/hw3/staging-other"
EVENT_TARGET_BYTES=104857600 reject EVENT_TARGET_BYTES init
EVENT_TARGET_BYTES=18446744074000000000 reject EVENT_TARGET_BYTES init
mkdir "$root/hw3/input"
echo keep >"$root/hw3/input/foreign"
for file in metadata events.csv; do
  echo original >"$root/hw3/input/$file"
  reject 'incomplete /hw3/input' init
  [[ $(cat "$root/hw3/input/$file") == original && $(cat "$root/hw3/input/foreign") == keep ]]
  rm "$root/hw3/input/$file"
done
rm "$root/hw3/input/foreign"; rmdir "$root/hw3/input"
[[ ! -e $root/writes ]]
status=0
fail_generate=yes init 2>"$root/error" || status=$?
[[ $status == 9 ]]
grep -Fx 'generator stopped mid-stream' "$root/error" >/dev/null
assert_unpublished() {
  local stages=("$root"/hw3/staging-*)
  [[ ! -e $root/hw3/input && ${#stages[@]} == 1 && -d $root/hw3/staging-other ]]
}
mock_bytes=209715199 reject 'input too small' init
assert_unpublished
good='rows=10 valid=9 bad=1'
invalid=('' 'rows=10 valid=9' 'rows=9 valid=9 bad=1' 'rows=9007199254740993 valid=9007199254740992 bad=0' "$good"$'\n\n' "$good"$'\n'"$good"$'\n')
for metadata in "${invalid[@]}"; do
  mock_metadata=$metadata reject 'invalid metadata' init
  assert_unpublished
done
EVENT_TARGET_BYTES=0234881024 init
[[ $(cat "$root/hw3/input/events.csv") == row && $(cat "$root/hw3/input/metadata") == "$good" ]]
rm "$root/writes"
EVENT_TARGET_BYTES=42 init # reuse the published input
mock_bytes=209715199 reject 'input too small' init
for metadata in "${invalid[@]}"; do
  printf '%s' "$metadata" >"$root/hw3/input/metadata"
  reject 'invalid metadata' init
done
[[ ! -e $root/writes ]]

fixture=evidence/hadoop/full-20261208T074405Z-T69AiJ
check_fsck 3 "$fixture/before-fsck.txt"
check_fsck 2 "$fixture/down-fsck.txt"
check_fsck 3 "$fixture/restored-fsck.txt"
sed 's/Live_repl=3/Live_repl=2/' "$fixture/before-fsck.txt" >"$root/fsck"
reject 'Live_repl: expected 3, got 2' check_fsck 3 "$root/fsck"
sed '/Under-replicated blocks:/d' "$fixture/before-fsck.txt" >"$root/fsck"
reject 'under-replicated blocks: expected 0, got <missing>' check_fsck 3 "$root/fsck"
check_combiner 100 7 7 100
reject 'не подтверждён' check_combiner 0 7 7 100
reject 'не подтверждён' check_combiner 100 0 7 100
reject 'не подтверждён' check_combiner 100 7 100 100
echo 'Hadoop script checks passed'
