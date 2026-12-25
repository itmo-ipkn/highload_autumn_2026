#!/usr/bin/env bash
# Run with bash tests/integration.sh when ports 19092, 29092 and 39092 are free.
set -euo pipefail
cd "$(dirname "$0")/.."
project="hw2-test-$(cat /proc/sys/kernel/random/uuid)"
export KEY_MODE=user_id EVENTS_PER_SECOND=20 POISON_RATE=0.02 PROCESSING_DELAY_MS=20
export EVENTS_TOPIC=events DLT_TOPIC=events.dlt CONSUMER_GROUP=events-processor
export POSTGRES_HOST=postgres POSTGRES_PORT=5432
export KAFKA_BOOTSTRAP_SERVERS=kafka-1:9092,kafka-2:9092,kafka-3:9092

dc() { docker compose -p "$project" "$@"; }
group() {
    dc exec -T kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh \
        --bootstrap-server kafka-1:9092 --group "$CONSUMER_GROUP" "$@"
}
check() {
    dc run --rm -T verify python - "$1" < tests/check_pipeline.py
    dc run --rm -T verify
}
trap 'dc down -v --rmi local' EXIT
dc up -d --build
dc build verify
sleep 20
dc stop producer-{1..3}
dc logs producer-{1..3} | grep 'queued='
check 1

dc stop consumer-{1..3}
group --reset-offsets --topic events --to-earliest --execute
dc start consumer-{1..3}
check 2
