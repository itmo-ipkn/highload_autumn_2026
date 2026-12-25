#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
exec 9<scripts/common.sh
flock -n 9 || { echo "Another experiment is running" >&2; exit 1; }

project="lab-$(cat /proc/sys/kernel/random/uuid)"
work=$(mktemp -d)
export EVENTS_TOPIC=events DLT_TOPIC=events.dlt CONSUMER_GROUP=events-processor
export EVENTS_PER_SECOND=20 PROCESSING_DELAY_MS=20 POISON_RATE=0.02
export POSTGRES_HOST=postgres POSTGRES_PORT=5432
export KAFKA_BOOTSTRAP_SERVERS=kafka-1:9092,kafka-2:9092,kafka-3:9092
producers=(producer-1 producer-2 producer-3)
cat > "$work/lab.yaml" <<'YAML'
x-lab: &lab
  ports: !reset []
  environment:
    KAFKA_HEAP_OPTS: "-Xms128m -Xmx384m"
services:
  consumer-1:
    environment:
      GITHUB_LOGIN: ${GITHUB_LOGIN:-Rusgalll}
  kafka-1: *lab
  kafka-2: *lab
  kafka-3: *lab
YAML

dc() { docker compose -p "$project" -f docker-compose.yaml -f "$work/lab.yaml" "$@"; }
quiet() { dc "$@" >>"$work/log" 2>&1 || { tail -12 "$work/log" >&2; return 1; }; }
title() {
    if [[ -t 1 && -z ${NO_COLOR:-} ]]; then printf '\033[1;36m%s\033[0m\n' "$*"
    else echo "$*"; fi
}
cleanup() {
    local rc=$?
    trap - EXIT INT TERM
    if ! quiet --profile tools down -v --rmi local --timeout 5; then
        echo "Cleanup failed: $project ($work)" >&2
        exit 1
    fi
    rm -f "$work/lab.yaml" "$work/log" "$work/group"
    rmdir "$work"
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

sql() { dc exec -T postgres sh -c 'psql -XAt -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "$1"' sh "$1"; }
rows() { sql 'SELECT count(*) FROM processed_events'; }
group() {
    dc exec -T kafka-3 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka-3:9092 \
        --describe --group events-processor --timeout 8000 2>>"$work/log" |
        awk '$1=="events-processor"{print $3,$4,$5,$6,$NF}' | sort > "$work/group"
}
show_group() {
    awk 'BEGIN{print "Partition   Committed    End    Lag    Owner"}
         {printf "%-12s%-13s%-7s%-7s%s\n",$1,$2,$3,$4,$5}' "$work/group"
}
wait_group() {
    local end=$((SECONDS+120))
    while ((SECONDS < end)); do
        if group && awk -v mode="$1" '
          $2 ~ /^[0-9]+$/ && $2>0 && $5 ~ /^consumer-/ {
            owners[$5]=1; n++; lag+=$4
          }
          END{exit !(n==3 && (mode=="drain" ? lag==0 : length(owners)==mode))}
        ' "$work/group"; then return; fi
        sleep 2
    done
    show_group
    echo "Timeout waiting for group: $1" >&2
    return 1
}
start_lab() {
    export KEY_MODE="$1"
    title "KEY_MODE=$1 | 3 x 20 events/s | starting isolated cluster..."
    quiet up -d --build
    quiet build verify
    dc exec -T consumer-1 sh -c 'echo "$GITHUB_LOGIN $(date -u +%FT%TZ)"'
    wait_group 3
}
finish_lab() {
    quiet stop "${producers[@]}"
    local total result rc=0
    total=$(dc logs --no-log-prefix "${producers[@]}" | awk '
      /queued=.*delivered=.*failed=0 pending=0/ {
        for(i=1;i<=NF;i++) if($i~/^delivered=/){split($i,a,"="); sum+=a[2]; n++}
      } END{if(n!=3) exit 1; print sum}') || {
        echo "Check producer delivery errors" >&2; return 1; }
    wait_group drain
    title "Delivered: $total | Lag: 0 on all partitions | verify"
    result=$(dc run --rm -T verify 2>>"$work/log") || rc=$?
    echo "$result"
    if [[ $result != *"Order violations:"* ]]; then tail -10 "$work/log" >&2; return 1; fi
    awk -v total="$total" '/^Users:/{ok=($5+$9==total)} END{exit !ok}' <<<"$result" || {
        echo "Delivery count mismatch" >&2; return 1; }
    if ((rc!=0)); then
        [[ $KEY_MODE == none && $rc == 1 && $result == *"Missing seq: 0 |"* ]] || return 1
    fi
}
