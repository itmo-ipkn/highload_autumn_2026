#!/usr/bin/env python3
"""Verify the sink against the source of truth.

Checks:

1. for every user the ``seq`` values are gap-free, taking ``events.dlt``
   into account (a seq that is missing from the sink but present in the
   DLT is not considered lost);
2. how many duplicate deliveries were discarded by idempotent writes;
3. how many times an event with a smaller ``seq`` was inserted into the
   sink after an event with a larger ``seq`` (order violations).

The first line contains the GitHub login and the current UTC time, which
makes screenshots attributable.
"""

import argparse
import json
import os
import sys
import time
import uuid
from collections import defaultdict

import psycopg
from confluent_kafka import Consumer, KafkaError, TopicPartition

from common import (
    BOOTSTRAP_SERVERS,
    DLT_TOPIC,
    POSTGRES_DSN,
    utc_now_iso,
)


def fetch_dlt_events(timeout):
    """Read events.dlt from the beginning without joining a consumer group."""
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "group.id": f"verify-{uuid.uuid4()}",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    try:
        metadata = consumer.list_topics(DLT_TOPIC, timeout=10)
        topic = metadata.topics.get(DLT_TOPIC)
        if topic is None or topic.error is not None:
            raise RuntimeError(f"topic {DLT_TOPIC} is not available")

        partitions = sorted(topic.partitions)
        assignment = []
        targets = {}
        for partition in partitions:
            low, high = consumer.get_watermark_offsets(
                TopicPartition(DLT_TOPIC, partition), timeout=10
            )
            assignment.append(TopicPartition(DLT_TOPIC, partition, low))
            targets[partition] = high

        consumer.assign(assignment)
        expected = sum(
            targets[partition] - topic_partition.offset
            for partition, topic_partition in zip(partitions, assignment)
        )
        events = []
        deadline = time.monotonic() + timeout
        while expected > 0 and time.monotonic() < deadline:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise RuntimeError(f"failed to read {DLT_TOPIC}: {msg.error()}")
            if msg.partition() not in targets or msg.offset() >= targets[msg.partition()]:
                continue
            headers = {
                key: (value.decode(errors="replace") if value else "")
                for key, value in (msg.headers() or [])
            }
            try:
                value = json.loads(msg.value())
            except (TypeError, ValueError):
                value = {}
            events.append(
                {
                    "value": value,
                    "headers": headers,
                    "partition": msg.partition(),
                    "offset": msg.offset(),
                }
            )
            expected -= 1
        if expected > 0:
            print(
                f"warning: read {len(events)} DLT events, {expected} were not read before timeout",
                file=sys.stderr,
            )
        return events
    finally:
        consumer.close()


def load_sink():
    with psycopg.connect(POSTGRES_DSN, connect_timeout=10) as connection:
        rows = connection.execute(
            "SELECT user_id, seq, event_id, insert_order "
            "FROM sink_events ORDER BY user_id, insert_order"
        ).fetchall()
        duplicate_row = connection.execute(
            "SELECT duplicates FROM dedup_stats WHERE id = 1"
        ).fetchone()
    duplicates = duplicate_row[0] if duplicate_row else 0
    return rows, duplicates


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--dlt-timeout",
        type=float,
        default=30.0,
        help="seconds to wait while reading events.dlt (default: 30)",
    )
    args = parser.parse_args()

    # Required first line: GitHub login + current time.
    login = os.getenv("GITHUB_LOGIN", "cry1s")
    print(f"{login} {utc_now_iso()}")

    dlt_events = fetch_dlt_events(args.dlt_timeout)
    dlt_seqs = defaultdict(set)
    dlt_headers = defaultdict(list)
    unparsed_dlt = 0
    for item in dlt_events:
        value = item["value"]
        user_id = value.get("user_id")
        seq = value.get("seq")
        if user_id is None or seq is None:
            unparsed_dlt += 1
            continue
        dlt_seqs[user_id].add(int(seq))
        dlt_headers[user_id].append(item["headers"])

    rows, duplicates = load_sink()

    sink_sequences = defaultdict(list)
    for user_id, seq, _event_id, _insert_order in rows:
        sink_sequences[user_id].append(int(seq))

    users = sorted(set(sink_sequences) | set(dlt_seqs))
    gaps_total = 0
    order_violations = 0
    user_lines = []

    for user_id in users:
        sequences = sink_sequences.get(user_id, [])
        poison_sequences = dlt_seqs.get(user_id, set())
        present = set(sequences) | poison_sequences
        max_seq = max(present) if present else 0
        missing = [seq for seq in range(1, max_seq + 1) if seq not in present]
        gaps_total += len(missing)

        running_max = 0
        violations = 0
        for seq in sequences:
            if seq < running_max:
                violations += 1
            if seq > running_max:
                running_max = seq
        order_violations += violations

        status = "OK" if not missing else "GAPS"
        line = (
            f"  {user_id}: seq 1..{max_seq} {status} "
            f"(sink={len(sequences)}, dlt={len(poison_sequences)}, "
            f"order_violations={violations})"
        )
        if missing:
            shown = ", ".join(str(seq) for seq in missing[:10])
            suffix = "" if len(missing) <= 10 else f" ... (+{len(missing) - 10})"
            line += f" missing=[{shown}{suffix}]"
        user_lines.append(line)

    print("=== sink / dlt verification ===")
    print(f"sink events       : {len(rows)}")
    print(f"dlt events        : {len(dlt_events)}")
    print(f"users             : {len(users)}")
    print(f"duplicates dropped: {duplicates}")
    print(f"order violations  : {order_violations}")
    print(f"seq gaps          : {gaps_total}")
    if unparsed_dlt:
        print(f"unparsed DLT rows : {unparsed_dlt}")
    print("")
    print("per-user seq coverage (sink + events.dlt):")
    print("\n".join(user_lines))
    print("")

    if dlt_events:
        print("sample DLT headers:")
        for user_id in sorted(dlt_headers):
            for headers in dlt_headers[user_id][:1]:
                reason = headers.get("error_reason", "")
                original = (
                    f"{headers.get('original_topic', '?')}"
                    f"[{headers.get('original_partition', '?')}]"
                    f"@{headers.get('original_offset', '?')}"
                )
                print(f"  {user_id}: {original} reason={reason}")
            break
        print("")

    if gaps_total:
        print("RESULT: FAIL (some seq values are present neither in the sink nor in events.dlt)")
        return 1
    print("RESULT: PASS (no seq gaps; every seq is in the sink or in events.dlt)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
