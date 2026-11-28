#!/usr/bin/env bash
# Run a Kafka CLI tool inside a running broker container of this project.
#
#   scripts/kafka-cli.sh kafka-topics.sh --describe --topic events
#   scripts/kafka-cli.sh kafka-metadata-quorum.sh describe --status
#   NODE=kafka-3 scripts/kafka-cli.sh kafka-consumer-groups.sh --describe --group events-processor
#
# --bootstrap-server is added automatically (all three internal listeners)
# unless it is already present. Without NODE the first running node is used,
# so the script keeps working while some brokers are stopped.
set -euo pipefail
cd "$(dirname "$0")/.."

tool=${1:?usage: $0 <kafka-tool.sh> [args...]}
shift

node=${NODE:-}
if [[ -z "${node}" ]]; then
  for n in kafka-1 kafka-2 kafka-3; do
    if [[ -n "$(docker compose ps --status running -q "${n}" 2>/dev/null)" ]]; then
      node=${n}
      break
    fi
  done
fi
[[ -n "${node}" ]] || { echo "no running kafka node" >&2; exit 1; }

args=("$@")
if [[ " $* " != *" --bootstrap-server "* ]]; then
  args=(--bootstrap-server kafka-1:9092,kafka-2:9092,kafka-3:9092 "${args[@]}")
fi

exec docker compose exec -T -e KAFKA_HEAP_OPTS=-Xmx128m "${node}" "/opt/kafka/bin/${tool}" "${args[@]}"
