#!/usr/bin/env bash
# Use the separate controller as a CLI host, even if broker 1 or 2 is down.
set -euo pipefail
cd "$(dirname "$0")/.."
printf '%s\n' "$(date -u '+%Y-%m-%dT%H:%M:%SZ')"
case "${1:-topics}" in
  topics)
    docker compose exec -T controller /opt/kafka/bin/kafka-topics.sh \
      --bootstrap-server kafka3:9092 --describe --topic 'events(\.dlt)?' |
      sed -E 's/TopicId: [^[:space:]]+[[:space:]]+//; s/[[:space:]]+Elr:.*//'
    ;;
  group)
    docker compose exec -T controller /opt/kafka/bin/kafka-consumer-groups.sh \
      --bootstrap-server kafka3:9092 --group events-processor --describe --timeout 10000
    ;;
  sink)
    docker compose exec -T db psql -U events -d events -P pager=off -c \
      'SELECT write_id,user_id,seq,pod_id,partition_id,kafka_offset FROM processed ORDER BY write_id DESC LIMIT 8'
    ;;
  *) echo "Use: $0 [topics|group|sink]" >&2; exit 2 ;;
esac
