#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

: "${GITHUB_LOGIN:?set GITHUB_LOGIN}"
export RUN_ID=${RUN_ID:-exp1-$(date +%Y%m%d-%H%M%S)}
export KEY_MODE=user_id
export PRODUCERS=${PRODUCERS:-3}
export USERS_PER_PRODUCER=${USERS_PER_PRODUCER:-10}
export EVENTS_PER_USER=${EVENTS_PER_USER:-300}
export RATE_PER_PRODUCER=${RATE_PER_PRODUCER:-40}
KILL_AFTER=${KILL_AFTER:-30}
RESTART_AFTER=${RESTART_AFTER:-40}
WATCH=${WATCH:-25}

out=runs/$RUN_ID
mkdir -p "$out"

now() { python3 -c 'import datetime; print(datetime.datetime.now(datetime.timezone.utc).strftime("%H:%M:%S.%f")[:-3])'; }
note() { echo "$(now) $*" | tee -a "$out/timeline.txt"; }
group() {
  scripts/kafka-cli.sh kafka-consumer-groups.sh --describe --group events-processor 2>/dev/null |
    awk '/^events-processor/ { split($7, id, "-"); print "p" $3, "committed=" $4, "end=" $5, "lag=" $6, "owner=" id[1] "-" id[2] }' | sort
}
psql_q() { docker compose exec -T postgres psql -U "${POSTGRES_USER:-sink}" -d "${POSTGRES_DB:-sink}" -At -F ' ' -c "$1"; }

note "run $RUN_ID: ${PRODUCERS}x${USERS_PER_PRODUCER}x${EVENTS_PER_USER}, rate ${RATE_PER_PRODUCER}/s per producer"
docker compose up -d --no-build consumer-1 consumer-2 consumer-3 >/dev/null 2>&1
start_ts=$(date -u +%Y-%m-%dT%H:%M:%SZ)
docker compose up -d --no-build producer-1 producer-2 producer-3 >/dev/null 2>&1
note "producers started"
sleep "$KILL_AFTER"

group | tee "$out/group-before-kill.txt"
victim_line=$(awk '{ lag = substr($4, 5) + 0; if (NR == 1 || lag > max) { max = lag; line = $0 } } END { print line }' "$out/group-before-kill.txt")
victim_part=$(awk '{print substr($1, 2)}' <<<"$victim_line")
victim=$(grep -o 'owner=consumer-[0-9]*' <<<"$victim_line" | cut -d= -f2)
note "kill -9 $victim (owns partition $victim_part): $victim_line"
docker compose kill -s SIGKILL "$victim" >/dev/null 2>&1
note "killed $victim"

for _ in $(seq 1 "$WATCH"); do
  echo "--- $(now)" >>"$out/group-after-kill.txt"
  group >>"$out/group-after-kill.txt"
  sleep 1
done
sleep $((RESTART_AFTER > WATCH ? RESTART_AFTER - WATCH : 0))
note "restart $victim"
docker compose start "$victim" >/dev/null 2>&1

for _ in $(seq 1 120); do
  running=$(docker compose ps --status running -q producer-1 producer-2 producer-3 | wc -l | tr -d ' ')
  lag=$(group | awk -F'lag=' '{split($2, a, " "); s += a[1]} END {print s}')
  [[ "$running" == 0 && "$lag" == 0 ]] && break
  sleep 5
done
note "producers finished, lag=$lag"

docker compose logs --no-log-prefix --since "$start_ts" producer-1 producer-2 producer-3 | grep "producer summary" >"$out/producers.log" || true
docker compose logs --since "$start_ts" consumer-1 consumer-2 consumer-3 |
  grep -E 'consumer starting|assigned|revoked|lost|first record|rewound|aborted|duplicate discarded|sent to dlt|commit failed' >"$out/consumers.log" || true

takeover=$(grep "partitions assigned" "$out/consumers.log" | grep -v "^$victim" | grep "p${victim_part}=" | head -1 || true)
note "takeover: ${takeover:-none found}"
resume_from=$(grep -o "p${victim_part}=[0-9]*" <<<"$takeover" | head -1 | cut -d= -f2)

if [[ -n "${resume_from:-}" ]]; then
  psql_q "select 'victim rows at or after resume offset', count(*), min(kafka_offset), max(kafka_offset) from events_sink where run_id='$RUN_ID' and consumer_pod='$victim' and kafka_partition=$victim_part and kafka_offset >= $resume_from" | tee "$out/sink.txt"
  psql_q "select 'duplicate attempts on that partition', count(*), min(kafka_offset), max(kafka_offset), string_agg(distinct consumer_pod, ',') from duplicate_attempts where run_id='$RUN_ID' and kafka_partition=$victim_part" | tee -a "$out/sink.txt"
  psql_q "select 'victim rows not matched by a duplicate attempt', count(*) from events_sink s where run_id='$RUN_ID' and consumer_pod='$victim' and kafka_partition=$victim_part and kafka_offset >= $resume_from and not exists (select 1 from duplicate_attempts d where d.event_id = s.event_id)" | tee -a "$out/sink.txt"
fi
psql_q "select 'duplicate attempts in run', count(*), count(distinct event_id) from duplicate_attempts where run_id='$RUN_ID'" | tee -a "$out/sink.txt"

set +e
docker compose run --rm --no-deps verify 2>/dev/null | tee "$out/verify.txt"
code=${PIPESTATUS[0]}
note "verify exit code $code; artifacts in $out"
exit "$code"
