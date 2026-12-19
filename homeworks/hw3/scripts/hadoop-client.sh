#!/usr/bin/env bash
set -euo pipefail
input=/hw3/input
wait_ready() {
  local end=$((SECONDS+180))
  until hdfs dfsadmin -report | grep '^Live datanodes (3):' >/dev/null && hdfs dfsadmin -safemode get | grep 'OFF' >/dev/null; do
    (( SECONDS < end )) || { echo 'HDFS not ready' >&2; return 1; }; sleep 2
  done
}
minimum=$((200*1024*1024))
validate_pair() {
  local dir=$1 bytes
  bytes=$(hdfs dfs -stat '%b' "$dir/events.csv")
  [[ $bytes =~ ^[0-9]+$ ]] && (( 10#$bytes >= minimum )) || { echo "input too small: $bytes" >&2; return 1; }
  hdfs dfs -cat "$dir/metadata" | LC_ALL=C awk '
    NR != 1 || !/^rows=[0-9]+ valid=[0-9]+ bad=[0-9]+$/ { exit 1 }
    {
      line = $0
      sub(/^rows=/, "", $1); sub(/^valid=/, "", $2); sub(/^bad=/, "", $3)
      # Add decimal digits directly: awk numbers can round large counters.
      i = length($1); j = length($2); k = length($3)
      while (i || j || k || carry) {
        sum = carry + (j ? substr($2, j--, 1) : 0) + (k ? substr($3, k--, 1) : 0)
        if (sum % 10 != (i ? substr($1, i--, 1) + 0 : 0)) exit 1
        carry = int(sum / 10)
      }
      valid = 1
    }
    END { if (NR != 1 || !valid) exit 1; print line }
  ' || { echo "invalid metadata in $dir: expected one line with rows = valid + bad" >&2; return 1; }
}
case ${1:?} in
init)
  wait_ready
  if hdfs dfs -test -e "$input"; then
    if hdfs dfs -test -f "$input/events.csv" && hdfs dfs -test -f "$input/metadata"; then
      validate_pair "$input"; exit
    fi
    echo "incomplete $input: expected events.csv and metadata; leaving existing input untouched" >&2; exit 1
  fi

  target=${EVENT_TARGET_BYTES:-234881024}
  # Strip leading zeroes and check the int64 limit before Bash arithmetic can wrap.
  target=${target#"${target%%[!0]*}"}
  if ! [[ $target =~ ^[0-9]{1,19}$ ]] || { [[ ${#target} == 19 && $target > 9223372036854775807 ]]; } || (( 10#$target < minimum )); then
    echo "EVENT_TARGET_BYTES: expected at least $minimum bytes, got ${EVENT_TARGET_BYTES:-234881024}" >&2; exit 1
  fi
  # Publish metadata and CSV together by renaming the staging directory.
  stage=/hw3/staging-$(cat /proc/sys/kernel/random/uuid)
  hdfs dfs -mkdir -p /hw3
  hdfs dfs -mkdir "$stage"
  cleanup_stage() {
    hdfs dfs -rm -r -f -skipTrash "$stage" >&2
    if [[ -n ${metadata:-} ]]; then rm -f "$metadata"; fi
  }
  metadata=''
  trap cleanup_stage EXIT
  trap 'exit 130' INT
  trap 'exit 143' TERM
  metadata=$(mktemp)

  events generate 2>"$metadata" | hdfs dfs -put - "$stage/events.csv" || {
    status=$?; cat "$metadata" >&2; exit "$status"
  }
  hdfs dfs -put "$metadata" "$stage/metadata"
  validate_pair "$stage"
  hdfs dfs -mv "$stage" "$input"
  trap - EXIT INT TERM
  rm -f "$metadata"
  ;;
job)
  args=(-input "$2" -output "$3" -mapper 'events map' -reducer 'events reduce')
  if [[ ${4:-} == combine ]]; then args+=(-combiner 'events reduce'); fi
  jars=(/opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-*.jar)
  # Avoid forking the full LocalJobRunner JVM for each Streaming subprocess under amd64 emulation.
  export HADOOP_CLIENT_OPTS="${HADOOP_CLIENT_OPTS:-} -Djdk.lang.Process.launchMechanism=VFORK"
  exec timeout -k 10s 240s hadoop jar "${jars[0]}" -D mapreduce.framework.name=local -D mapreduce.job.reduces=1 \
    "${args[@]}"
  ;;
*) exit 2;;
esac
