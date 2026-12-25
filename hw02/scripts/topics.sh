#!/usr/bin/env bash
set -euo pipefail
topics() {
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka1:9092,kafka2:9092,kafka3:9092 "$@"
}
for topic in events events.dlt; do
  options=()
  if [[ "$topic" = events ]]; then
    options+=(--config min.insync.replicas=2)
  fi
  topics --create --if-not-exists --topic "$topic" --partitions 3 --replication-factor 3 "${options[@]}"
done
topics --describe --topic 'events(\.dlt)?'
