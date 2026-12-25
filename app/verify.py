import json
import os
from collections import defaultdict
from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaException, TopicPartition

from app import sink


def read_dlt():
    topic = os.environ["DLT_TOPIC"]
    consumer = Consumer({
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        "group.id": "verify-dlt",
        "enable.auto.commit": False,
        "auto.offset.reset": "error",
        "allow.auto.create.topics": False,
    })
    events = {}
    try:
        metadata = consumer.list_topics(topic, timeout=10).topics[topic]
        if metadata.error:
            raise KafkaException(metadata.error)
        for partition in metadata.partitions:
            low, high = consumer.get_watermark_offsets(
                TopicPartition(topic, partition), timeout=10
            )
            if low == high:
                continue
            consumer.assign([TopicPartition(topic, partition, low)])
            while True:
                msg = consumer.poll(10)
                if msg is None:
                    raise TimeoutError(f"Incomplete DLT read: partition {partition}")
                if msg.error():
                    raise KafkaException(msg.error())
                if msg.offset() >= high:
                    break
                event = json.loads(msg.value())
                events[event["event_id"]] = (event["user_id"], event["seq"])
                if msg.offset() + 1 == high:
                    break
    finally:
        consumer.close()
    return events.values()


def analyze(rows, dead):
    seen = defaultdict(set)
    maximum = defaultdict(int)
    violations = 0
    for user, seq in rows:
        if seq < maximum[user]:
            violations += 1
        maximum[user] = max(maximum[user], seq)
        seen[user].add(seq)
    for user, seq in dead:
        seen[user].add(seq)

    gaps = {}
    for user, numbers in seen.items():
        missing = max(numbers) - len(numbers)
        if missing:
            gaps[user] = missing
    return len(seen), gaps, violations


def main():
    print(os.environ["GITHUB_LOGIN"], datetime.now(timezone.utc).isoformat(timespec="seconds"),
          flush=True)
    with sink.connect() as db, db.transaction():
        db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        rows = db.execute(
            "SELECT user_id, seq FROM processed_events ORDER BY write_id"
        ).fetchall()
        duplicates = db.execute("SELECT duplicates FROM sink_stats").fetchone()[0]
    dead = read_dlt()
    users, gaps, violations = analyze(rows, dead)
    print(f"Users: {users} | Sink: {len(rows)} | DLT (unique): {len(dead)}")
    print(f"Missing seq: {sum(gaps.values())} | Users with gaps: {len(gaps)}")
    print(f"Duplicates discarded: {duplicates}")
    print(f"Order violations: {violations}")
    for user, count in sorted(gaps.items()):
        print(f"  user_id={user} missing={count}")
    return int(bool(gaps or violations))


if __name__ == "__main__":
    raise SystemExit(main())
