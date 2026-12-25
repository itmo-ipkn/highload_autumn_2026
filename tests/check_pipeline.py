import json
import os
import sys
import time
from uuid import UUID
from collections import Counter

from confluent_kafka import Consumer, TopicPartition

from app import sink


def messages(client, topic):
    for partition in range(3):
        tp = TopicPartition(topic, partition)
        low, high = client.get_watermark_offsets(tp, timeout=10)
        assert low == 0
        client.assign([TopicPartition(topic, partition, low)])
        for offset in range(high):
            msg = client.poll(10)
            assert msg and not msg.error() and msg.offset() == offset
            yield msg


def check(client, run):
    normal, poison = {}, {}
    owners = {}
    partitions = {}
    seq = Counter()
    ends = Counter()
    for msg in messages(client, "events"):
        event = json.loads(msg.value())
        user = event["user_id"]
        assert UUID(user).version == 4
        pod = dict(msg.headers())["producer-id"].decode()
        assert owners.setdefault(user, pod) == pod
        assert msg.key() == user.encode()
        assert partitions.setdefault(user, msg.partition()) == msg.partition()
        seq[user] += 1
        assert event["seq"] == seq[user]
        ends[msg.partition()] += 1
        key = msg.partition(), msg.offset()
        if event["payload"]["poison"]:
            poison[key] = msg.value()
        else:
            normal[key] = event["event_id"], user, event["seq"]
    assert normal and poison and len(ends) == 3
    assert Counter(owners.values()) == {"1": 10, "2": 10, "3": 10}

    deadline = time.monotonic() + 90
    while True:
        offsets = client.committed([TopicPartition("events", p) for p in ends], timeout=10)
        committed = {tp.partition: tp.offset for tp in offsets}
        if committed == ends:
            break
        if time.monotonic() > deadline:
            raise TimeoutError(f"{committed=} {ends=}")
        time.sleep(1)

    with sink.connect() as db:
        rows = db.execute("""
            SELECT partition_id, kafka_offset, event_id::text, user_id, seq, consumer_id
            FROM processed_events WHERE topic = 'events' ORDER BY write_id
        """).fetchall()
        duplicates = db.execute("SELECT duplicates FROM sink_stats").fetchone()[0]
    assert len(rows) == len(normal)
    assert {(p, o): (eid, u, s) for p, o, eid, u, s, _ in rows} == normal
    assert duplicates == (run - 1) * len(normal), duplicates
    assert {row[-1] for row in rows} == {1, 2, 3}

    dead = Counter()
    for msg in messages(client, "events.dlt"):
        headers = dict(msg.headers())
        assert headers["original-topic"] == b"events" and headers["error"]
        key = int(headers["original-partition"]), int(headers["original-offset"])
        assert poison[key] == msg.value()
        dead[key] += 1
    assert dead == {key: run for key in poison}
    print(f"PASS run={run} offsets={committed} sink={len(rows)} DLT={dead.total()} duplicates={duplicates}")


if __name__ == "__main__":
    client = Consumer({
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        "group.id": os.environ["CONSUMER_GROUP"],
        "enable.auto.commit": False,
    })
    try:
        check(client, int(sys.argv[1]))
    finally:
        client.close()
