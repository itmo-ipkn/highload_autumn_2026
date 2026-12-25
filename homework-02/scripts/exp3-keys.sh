#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
: "${GITHUB_LOGIN:?set GITHUB_LOGIN}"
export PRODUCERS=3 USERS_PER_PRODUCER=10 EVENTS_PER_USER=300
export RATE_PER_PRODUCER=40 PROCESSING_DELAY_MS=20 POISON_RATE=0.02
producers=(producer-1 producer-2 producer-3)
pair=exp3-$(date +%Y%m%d-%H%M%S)
mkdir -p runs
mkdir "runs/$pair"

running=$(docker compose ps --status running -q "${producers[@]}")
[[ -z "$running" ]] || { echo "Producers already running" >&2; exit 1; }

wait_for_drain() {
  local group
  for _ in {1..120}; do
    group=$(scripts/kafka-cli.sh kafka-consumer-groups.sh --describe --group events-processor)
    if awk '$1=="events-processor" && $2=="events" && $6=="0" && $7!="-" {seen[$3]=1}
      END {exit !(seen[0] && seen[1] && seen[2])}' <<<"$group"; then
      echo "$group"
      return 0
    fi
    sleep 3
  done
  echo "Timed out waiting for all three partitions" >&2
  return 1
}

docker compose up -d --no-build consumer-1 consumer-2 consumer-3
for mode in user_id none; do
  export KEY_MODE=$mode RUN_ID=$pair-${mode:0:1}
  out=runs/$pair/$mode
  mkdir "$out"
  echo "KEY_MODE=$mode RUN_ID=$RUN_ID artifacts=$out"
  docker compose up -d --no-build --no-deps "${producers[@]}"
  docker compose wait "${producers[@]}"
  docker compose logs --no-log-prefix "${producers[@]}" >"$out/producers.log"
  grep 'producer summary' "$out/producers.log"
  expected=0
  if [[ $mode == none ]]; then expected=3000; fi
  [[ $(grep -cE "producer summary.*complete=true .*acked=3000 failed=0 uncertain=0 .*acked_nil_key=$expected$" "$out/producers.log") == 3 ]] ||
    { echo "Unexpected producer totals or keys" >&2; exit 1; }
  wait_for_drain | tee "$out/group.txt"
  docker compose run --rm --no-deps verify | tee "$out/verify.txt"
  grep -q '^status: FINAL' "$out/verify.txt"
  docker compose exec -T postgres psql -X -v ON_ERROR_STOP=1 -v run="$RUN_ID" \
    -U "${POSTGRES_USER:-sink}" -d "${POSTGRES_DB:-sink}" <<'SQL' | tee "$out/distribution.txt"
SELECT kafka_partition, count(*) AS events, count(DISTINCT user_id) AS users
FROM events_sink WHERE run_id=:'run' GROUP BY 1 ORDER BY 1;

SELECT partitions, count(*) AS users FROM (
  SELECT user_id, count(DISTINCT kafka_partition) AS partitions
  FROM events_sink WHERE run_id=:'run' GROUP BY user_id
) per_user GROUP BY 1 ORDER BY 1;

SELECT late.user_id, prior.seq AS earlier_seq, prior.kafka_partition AS earlier_p,
       late.seq AS later_seq, late.kafka_partition AS later_p,
       prior.user_ord AS earlier_ord, late.user_ord AS later_ord
FROM events_sink late JOIN events_sink prior
  ON prior.user_id=late.user_id AND prior.run_id=late.run_id
  AND prior.seq=late.max_seq_before AND prior.user_ord<late.user_ord
WHERE late.run_id=:'run' AND late.out_of_order
ORDER BY late.user_id, late.user_ord LIMIT 1;
SQL
done
