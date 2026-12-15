import json
import os
import uuid
from bisect import bisect_right, insort
from collections import defaultdict
from datetime import datetime, timezone

import psycopg
from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaError, TopicPartition

from app.config import DATABASE_DSN, KAFKA_BOOTSTRAP_SERVERS


def read_dlt_events():
    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "group.id": f"verify-{uuid.uuid4()}",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            "enable.partition.eof": True,
            "client.id": "verify",
        }
    )
    events = {}
    try:
        metadata = consumer.list_topics("events.dlt", timeout=15)
        partitions = sorted(metadata.topics["events.dlt"].partitions)
        if not partitions:
            return events
        consumer.assign(
            [
                TopicPartition("events.dlt", partition, OFFSET_BEGINNING)
                for partition in partitions
            ]
        )
        finished = set()
        while len(finished) < len(partitions):
            message = consumer.poll(1.0)
            if message is None:
                continue
            error = message.error()
            if error is not None:
                if error.code() == KafkaError._PARTITION_EOF:
                    finished.add(message.partition())
                    continue
                raise RuntimeError(f"DLT read failed: {error}")
            event = json.loads(message.value())
            events[event["event_id"]] = event
    finally:
        consumer.close()
    return events


def missing_sequences(sequences):
    if not sequences:
        return []
    return sorted(set(range(1, max(sequences) + 1)) - set(sequences))


def count_order_violations(events):
    ordered = sorted(events, key=lambda event: (event[3], str(event[0])))
    violations = 0
    previous_sequences = []
    for _, _, seq, _ in ordered:
        violations += len(previous_sequences) - bisect_right(previous_sequences, seq)
        insort(previous_sequences, seq)
    return violations


def main():
    github_login = os.getenv("GITHUB_LOGIN", "unknown")
    print(f"{github_login} {datetime.now(timezone.utc).isoformat()}")

    with psycopg.connect(DATABASE_DSN) as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT event_id, user_id, seq, write_order
                FROM processed_events
                ORDER BY user_id, write_order
                """
            )
            sink_rows = cursor.fetchall()
            cursor.execute(
                "SELECT duplicate_count FROM processing_stats WHERE id = 1"
            )
            duplicate_count = cursor.fetchone()[0]

    dlt_events = read_dlt_events()
    sink_by_user = defaultdict(list)
    sequences_by_user = defaultdict(set)
    sequence_event_ids = defaultdict(set)

    for event_id, user_id, seq, write_order in sink_rows:
        sink_by_user[user_id].append((event_id, user_id, seq, write_order))
        sequences_by_user[user_id].add(seq)
        sequence_event_ids[(user_id, seq)].add(str(event_id))

    for event in dlt_events.values():
        user_id = event["user_id"]
        seq = event["seq"]
        sequences_by_user[user_id].add(seq)
        sequence_event_ids[(user_id, seq)].add(event["event_id"])

    gaps = {
        user_id: missing_sequences(sequences)
        for user_id, sequences in sequences_by_user.items()
        if missing_sequences(sequences)
    }
    sequence_conflicts = sum(
        len(event_ids) - 1
        for event_ids in sequence_event_ids.values()
        if len(event_ids) > 1
    )
    order_violations = sum(
        count_order_violations(events) for events in sink_by_user.values()
    )

    print(f"users: {len(sequences_by_user)}")
    print(f"sink_events: {len(sink_rows)}")
    print(f"dlt_events: {len(dlt_events)}")
    print(f"sequence_gaps: {sum(len(missing) for missing in gaps.values())}")
    print(f"users_with_gaps: {len(gaps)}")
    print(f"sequence_conflicts: {sequence_conflicts}")
    print(f"duplicates_discarded: {duplicate_count}")
    print(f"order_violations: {order_violations}")

    for user_id, missing in sorted(gaps.items()):
        suffix = " ..." if len(missing) > 20 else ""
        print(f"missing {user_id}: {missing[:20]}{suffix}")

    return 1 if gaps or sequence_conflicts else 0


if __name__ == "__main__":
    raise SystemExit(main())
