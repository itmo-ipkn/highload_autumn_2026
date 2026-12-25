#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

: "${GITHUB_LOGIN:?set GITHUB_LOGIN}"
export RUN_ID=${RUN_ID:-exp2-$(date +%Y%m%d-%H%M%S)}
export KEY_MODE=user_id
export PRODUCERS=${PRODUCERS:-3}
export USERS_PER_PRODUCER=${USERS_PER_PRODUCER:-10}
export EVENTS_PER_USER=${EVENTS_PER_USER:-300}
export RATE_PER_PRODUCER=${RATE_PER_PRODUCER:-20}
export KAFKA_CLIENT_LOG_LEVEL=${KAFKA_CLIENT_LOG_LEVEL:-info}
FIRST_AFTER=${FIRST_AFTER:-20}
SECOND_AFTER=${SECOND_AFTER:-30}
HOLD=${HOLD:-60}
RESTORE_GAP=${RESTORE_GAP:-30}

out=runs/$RUN_ID
mkdir -p "$out"

now() { python3 -c 'import datetime; print(datetime.datetime.now(datetime.timezone.utc).strftime("%H:%M:%S.%f")[:-3])'; }
note() { echo "$(now) $*" | tee -a "$out/timeline.txt"; }
kexec() {
  local node=$1 tool=$2
  shift 2
  docker compose exec -T -e KAFKA_HEAP_OPTS=-Xmx128m "$node" timeout 20 "/opt/kafka/bin/$tool" --bootstrap-server "$node:9092" "$@" 2>&1 | grep -v -e '^Option --property' -e 'SLF4J' || true
}
running_node() {
  for n in kafka-1 kafka-2 kafka-3; do
    if [[ -n "$(docker compose ps --status running -q "$n" 2>/dev/null)" ]]; then echo "$n"; return; fi
  done
}
snap() {
  local label=$1 node
  node=$(running_node)
  (
    set +e +o pipefail
    echo "=== $(now) $label (via $node)"
    echo "--- quorum"
    kexec "$node" kafka-metadata-quorum.sh describe --status | grep -E 'LeaderId|LeaderEpoch|HighWatermark|Exception|Error|error' | head -5
    echo "--- topics"
    kexec "$node" kafka-topics.sh --describe --topic events | grep 'Partition:'
    kexec "$node" kafka-topics.sh --describe --topic events.dlt | grep 'Partition:'
    echo "--- group"
    kexec "$node" kafka-consumer-groups.sh --describe --group events-processor --state | tail -n +2
    kexec "$node" kafka-consumer-groups.sh --describe --group events-processor | awk '/^events-processor/ { print "p" $3, "committed=" $4, "end=" $5, "lag=" $6 }' | sort
  ) >>"$out/snapshots.txt"
  note "snapshot: $label"
}

leader=$(kexec kafka-1 kafka-metadata-quorum.sh describe --status | awk '/LeaderId/ { print $2 }')
coord=$(kexec kafka-1 kafka-consumer-groups.sh --describe --group events-processor --state | awk '/^events-processor/ { gsub(/[()]/, "", $3); print $3 }')
first=kafka-${leader:?no quorum leader}
second=kafka-${coord:?no group coordinator}
if [[ "$second" == "$first" ]]; then
  for n in kafka-1 kafka-2 kafka-3; do [[ "$n" != "$first" ]] && { second=$n; break; }; done
fi
note "run $RUN_ID: quorum leader $first, group coordinator kafka-$coord; stop order: $first, then $second"

docker compose up -d --no-build consumer-1 consumer-2 consumer-3 >/dev/null 2>&1
sleep 5
start_ts=$(date -u +%Y-%m-%dT%H:%M:%SZ)
snap "before"
docker compose up -d --no-build producer-1 producer-2 producer-3 >/dev/null 2>&1
note "producers started"
sleep "$FIRST_AFTER"

note "stop $first"
docker compose stop "$first" >/dev/null 2>&1
note "stopped $first"
snap "one broker down ($first)"
sleep "$SECOND_AFTER"

note "stop $second"
docker compose stop "$second" >/dev/null 2>&1
note "stopped $second"
snap "two brokers down ($first, $second)"
sleep $((HOLD / 2))
snap "two brokers down, +$((HOLD / 2))s"
sleep $((HOLD / 2))

note "start $first"
docker compose start "$first" >/dev/null 2>&1
note "started $first"
sleep 10
snap "one broker back ($first)"
sleep "$RESTORE_GAP"

note "start $second"
docker compose start "$second" >/dev/null 2>&1
note "started $second"
sleep 15
snap "all brokers back"

for _ in $(seq 1 120); do
  running=$(docker compose ps --status running -q producer-1 producer-2 producer-3 | wc -l | tr -d ' ')
  lag=$(kexec kafka-1 kafka-consumer-groups.sh --describe --group events-processor | awk '/^events-processor/ { s += $6 } END { print s + 0 }')
  [[ "$running" == 0 && "$lag" == 0 ]] && break
  sleep 5
done
note "producers finished, lag=$lag"
snap "final"

docker compose logs --no-log-prefix --since "$start_ts" producer-1 producer-2 producer-3 >"$out/producers.log"
docker compose logs --since "$start_ts" consumer-1 consumer-2 consumer-3 |
  grep -vE 'msg=progress|msg="sent to dlt"|processing failed' >"$out/consumers.log" || true
docker compose logs --since "$start_ts" consumer-1 consumer-2 consumer-3 | grep 'msg=progress' >"$out/consumers-progress.log" || true
for n in kafka-1 kafka-2 kafka-3; do
  docker compose logs --no-log-prefix --since "$start_ts" "$n" |
    grep -iE 'shrink|expand|isr|elr|elected|leader|fenc|controlled shutdown|quorum|unfenced|registration' >"$out/$n.log" || true
done

set +e
docker compose run --rm --no-deps verify 2>/dev/null | tee "$out/verify.txt"
code=${PIPESTATUS[0]}
note "verify exit code $code; artifacts in $out"
exit "$code"
