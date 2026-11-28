#!/bin/sh
set -eu
kafka_topics="${KAFKA_BIN:-/opt/kafka/bin}/kafka-topics.sh"
bootstrap="${BOOTSTRAP_SERVERS:-broker-1:29092,broker-2:29092,broker-3:29092}"
create_topic() {
    attempts=0
    until "$kafka_topics" --bootstrap-server "$bootstrap" --create --if-not-exists \
        --topic "$1" --partitions 3 --replication-factor 3 --config "min.insync.replicas=$2"; do
        attempts=$((attempts + 1))
        [ "$attempts" -lt 10 ] || return 1
        sleep 2
    done
    "$kafka_topics" --bootstrap-server "$bootstrap" --describe --topic "$1"
}
create_topic events 2
create_topic events.dlt 1
