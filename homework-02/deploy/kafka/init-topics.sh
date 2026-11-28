#!/usr/bin/env bash
# Idempotent topic setup for the hw2 cluster. Run by the kafka-init service.
#
#   events      3 partitions, RF=3, min.insync.replicas=2  (TASK2)
#   events.dlt  3 partitions, RF=3, min.insync.replicas=2  (RF from TASK2;
#               min ISR=2 is our choice: a DLT ack lets the consumer commit
#               the source offset, so the DLT copy must be as durable as the
#               source record)
#
# Existing topics are never deleted or recreated. If their partition count or
# replication factor differs from the expected one the script fails loudly.
set -euo pipefail

: "${BOOTSTRAP:?BOOTSTRAP is required}"
BIN=/opt/kafka/bin

ensure_topic() {
  local topic=$1 partitions=$2 rf=$3 configs=$4

  echo "==> ${topic}: create if missing (partitions=${partitions}, rf=${rf}, ${configs})"
  "${BIN}/kafka-topics.sh" --bootstrap-server "${BOOTSTRAP}" \
    --create --if-not-exists --topic "${topic}" \
    --partitions "${partitions}" --replication-factor "${rf}" \
    --config "${configs}"

  # --if-not-exists ignores --config for an existing topic, so re-apply it.
  "${BIN}/kafka-configs.sh" --bootstrap-server "${BOOTSTRAP}" \
    --alter --entity-type topics --entity-name "${topic}" \
    --add-config "${configs}"

  local summary
  summary=$("${BIN}/kafka-topics.sh" --bootstrap-server "${BOOTSTRAP}" \
    --describe --topic "${topic}" | head -n 1)
  echo "${summary}"

  if ! grep -q "PartitionCount: ${partitions}[[:space:]]" <<<"${summary}" ||
     ! grep -q "ReplicationFactor: ${rf}[[:space:]]" <<<"${summary}"; then
    echo "ERROR: ${topic} exists with unexpected partitions or replication factor" >&2
    exit 1
  fi
}

ensure_topic events     3 3 min.insync.replicas=2
ensure_topic events.dlt 3 3 min.insync.replicas=2

echo "==> final layout"
"${BIN}/kafka-topics.sh" --bootstrap-server "${BOOTSTRAP}" --describe --topic events
"${BIN}/kafka-topics.sh" --bootstrap-server "${BOOTSTRAP}" --describe --topic events.dlt
echo "==> topics initialised"
