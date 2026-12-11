#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
case "${1:-}" in
  consumer|brokers|keyed|unkeyed) scenario=$1 ;;
  *) echo "Usage: $0 consumer|brokers|keyed|unkeyed" >&2; exit 2 ;;
esac
# Every experiment is an isolated Compose project; only its own volumes are reset.
export COMPOSE_PROJECT_NAME="credo7-hw2-$scenario"
export RUN_ID="$scenario"
export EVENTS_PER_PRODUCER=600
if [[ "$scenario" == brokers ]]; then export EVENTS_PER_PRODUCER=1800; fi
export KEY_MODE=user_id
if [[ "$scenario" == unkeyed ]]; then export KEY_MODE=none; fi
mkdir -p evidence
log="evidence/$scenario.log"
exec > >(tee "$log") 2>&1
printf '%s %s scenario=%s\n' "${GITHUB_LOGIN:-credo7}" "$(date -u +%FT%TZ)" "$scenario"
case "$scenario" in
  consumer) echo 'HYPOTHESIS: SIGKILL causes rebalance and replay after last commit; unique sink + DLT keep every event.' ;;
  brokers) echo 'HYPOTHESIS: one node down allows writes with ISR=2; two down stop writes and controller quorum; recovery drains backlog.' ;;
  keyed) echo 'HYPOTHESIS: user_id keeps one user in one partition, so sink order is preserved.' ;;
  unkeyed) echo 'HYPOTHESIS: null keys spread one user across partitions; unequal consumer delays cause reordering, not loss.' ;;
esac
docker compose down -v --remove-orphans
docker compose build -q init
docker compose up -d --no-build --quiet-pull
cleanup() { docker compose start kafka1 kafka2 kafka3 >/dev/null 2>&1 || true; }
trap cleanup EXIT
sleep 8
if [[ "$scenario" == consumer ]]; then
  docker compose logs --no-color --tail=8 consumer1
  docker compose kill -s SIGKILL consumer1
  sleep 10
  docker compose logs --no-color --tail=15 consumer2 consumer3
  docker compose start consumer1
elif [[ "$scenario" == brokers ]]; then
  docker compose exec -T kafka3 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka3:9092 --describe --topic events
  docker compose stop kafka1
  sleep 5
  docker compose exec -T kafka3 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka3:9092 --describe --topic events
  docker compose stop kafka2
  sleep 35
  docker compose logs --no-color --tail=8 producer1 consumer1
  docker compose start kafka1 kafka2
fi
for pod in producer1 producer2 producer3; do
  id=$(docker compose ps -aq "$pod")
  code=$(docker wait "$id")
  if [[ "$code" != 0 ]]; then echo "$pod exited with $code"; exit 1; fi
done
if [[ "$scenario" == unkeyed ]]; then
  ./verify --wait 180
else
  ./verify --wait 180 --require-order
fi
docker compose logs --no-color consumer1 consumer2 consumer3 > "evidence/$scenario-consumers.log"
if [[ "$scenario" == brokers ]]; then
  docker compose logs --no-color producer1 producer2 producer3 > evidence/brokers-producers.log
fi
docker compose exec -T kafka3 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka3:9092 --group events-processor --describe
if [[ "$scenario" == brokers ]]; then
  docker compose exec -T kafka3 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka3:9092 --describe --topic events
fi
docker compose stop
trap - EXIT
