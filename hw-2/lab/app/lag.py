#!/usr/bin/env python3
"""Wait until the events-processor consumer group has no lag."""

import argparse
import sys
import time

from confluent_kafka import Consumer, TopicPartition

from common import BOOTSTRAP_SERVERS, CONSUMER_GROUP, EVENTS_TOPIC


def total_lag(timeout=10.0):
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "group.id": CONSUMER_GROUP,
            "enable.auto.commit": False,
        }
    )
    try:
        metadata = consumer.list_topics(EVENTS_TOPIC, timeout=timeout)
        topic = metadata.topics.get(EVENTS_TOPIC)
        if topic is None or topic.error is not None:
            raise RuntimeError(f"topic {EVENTS_TOPIC} is not available")
        partitions = sorted(topic.partitions)
        topic_partitions = [TopicPartition(EVENTS_TOPIC, p) for p in partitions]
        committed = consumer.committed(topic_partitions, timeout=timeout)
        lag = 0
        for partition, topic_partition in zip(partitions, committed):
            low, high = consumer.get_watermark_offsets(TopicPartition(EVENTS_TOPIC, partition), timeout=timeout)
            offset = topic_partition.offset
            if offset is None or offset < 0:
                offset = low
            lag += max(0, high - offset)
        return lag
    finally:
        consumer.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--timeout", type=float, default=180.0)
    parser.add_argument("--interval", type=float, default=2.0)
    args = parser.parse_args()

    deadline = time.monotonic() + args.timeout
    while True:
        try:
            lag = total_lag()
        except Exception as exc:  # noqa: BLE001 - report and retry
            print(f"lag check failed: {exc}", file=sys.stderr)
            lag = None
        else:
            print(f"consumer group lag: {lag}", flush=True)
            if lag == 0:
                return 0
        if time.monotonic() >= deadline:
            print(f"timed out waiting for the group to drain (last lag={lag})", file=sys.stderr)
            return 1
        time.sleep(args.interval)


if __name__ == "__main__":
    sys.exit(main())
