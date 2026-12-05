#!/usr/bin/env bash
set -euo pipefail

BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:-kafka-1:9092,kafka-2:9092,kafka-3:9092}"
TOPICS_BIN="/opt/kafka/bin/kafka-topics.sh"

echo "waiting for Kafka metadata on ${BOOTSTRAP}"
for attempt in $(seq 1 60); do
  if "$TOPICS_BIN" --bootstrap-server "$BOOTSTRAP" --list >/dev/null 2>&1; then
    break
  fi
  if [ "$attempt" -eq 60 ]; then
    echo "Kafka is not reachable" >&2
    exit 1
  fi
  sleep 2
done

create_topic() {
  local topic="$1"
  shift
  "$TOPICS_BIN" --bootstrap-server "$BOOTSTRAP" \
    --create --if-not-exists \
    --topic "$topic" \
    --partitions 3 \
    --replication-factor 3 \
    "$@"
}

create_topic events --config min.insync.replicas=2
create_topic events.dlt --config min.insync.replicas=2

"$TOPICS_BIN" --bootstrap-server "$BOOTSTRAP" --describe --topic events
"$TOPICS_BIN" --bootstrap-server "$BOOTSTRAP" --describe --topic events.dlt

echo "topics ready"
