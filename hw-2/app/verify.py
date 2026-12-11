import argparse
import json
import os
import time
import uuid
from collections import Counter, defaultdict

from confluent_kafka import Consumer, KafkaError, TopicPartition

from . import sink
from .common import bootstrap, now


def read_dlt(timeout=30):
    consumer = Consumer({
        "bootstrap.servers": bootstrap(), "group.id": f"verify-{uuid.uuid4()}",
        "enable.auto.commit": False, "enable.partition.eof": True,
    })
    events = []
    try:
        metadata = consumer.list_topics("events.dlt", timeout=10).topics["events.dlt"]
        if metadata.error:
            raise RuntimeError(str(metadata.error))
        ends = {}
        starts = []
        for partition in metadata.partitions:
            tp = TopicPartition("events.dlt", partition)
            low, high = consumer.get_watermark_offsets(tp, timeout=10)
            if low != 0:
                raise RuntimeError("DLT retention removed history; verification would be incomplete")
            if high > low:
                starts.append(TopicPartition("events.dlt", partition, low))
                ends[partition] = high
        if not starts:
            return events
        consumer.assign(starts)
        deadline = time.monotonic() + timeout
        while ends and time.monotonic() < deadline:
            message = consumer.poll(0.5)
            if message is None:
                continue
            if message.error():
                if message.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise RuntimeError(str(message.error()))
            end = ends.get(message.partition())
            if end is None:
                continue
            if message.offset() < end:
                headers = dict(message.headers() or [])
                for name in ("error", "source-topic", "source-partition", "source-offset"):
                    if not headers.get(name):
                        raise RuntimeError(f"missing DLT header: {name}")
                events.append(json.loads(message.value()))
            if message.offset() + 1 >= end:
                del ends[message.partition()]
        if ends:
            raise TimeoutError(f"DLT snapshot not fully read: {ends}")
        return events
    finally:
        consumer.close()


def analyze(expected, processed, dlt, duplicates):
    expected_by_id = {event["event_id"]: event for event in expected}
    good = {event["event_id"]: event for event in processed}
    bad = {event["event_id"]: event for event in dlt}
    observed = good | bad
    missing = sorted(set(expected_by_id) - set(observed))
    unexpected = sorted(set(observed) - set(expected_by_id))
    invalid = []
    overlap = good.keys() & bad.keys()
    for event_id, event in observed.items():
        original = expected_by_id.get(event_id)
        if original is None:
            continue
        wrong_identity = any(event[field] != original[field] for field in ("user_id", "seq"))
        poison = original["payload"]["poison"]
        wrong_destination = (poison and event_id not in bad) or (not poison and event_id not in good)
        if wrong_identity or wrong_destination or event_id in overlap:
            invalid.append(event_id)

    expected_sequences = defaultdict(set)
    observed_sequences = defaultdict(set)
    for event in expected:
        expected_sequences[event["user_id"]].add(event["seq"])
    for event in observed.values():
        observed_sequences[event["user_id"]].add(event["seq"])
    gaps = {}
    for user, seqs in expected_sequences.items():
        missing_seq = sorted(set(range(1, max(seqs) + 1)) - observed_sequences[user])
        if missing_seq:
            gaps[user] = missing_seq

    maximum = defaultdict(int)
    violations = 0
    for event in processed:
        user, seq = event["user_id"], event["seq"]
        violations += seq < maximum[user]
        maximum[user] = max(seq, maximum[user])
    return {
        "generated": len(expected), "sink": len(good), "dlt_unique": len(bad),
        "dlt_records": len(dlt), "dlt_duplicates": len(dlt) - len(bad),
        "duplicates_discarded": duplicates, "order_violations": violations,
        "missing_events": len(missing), "missing_sample": missing[:10],
        "seq_gaps": gaps, "unexpected_events": len(unexpected), "invalid_events": len(invalid),
        "per_consumer": dict(Counter(event["consumer_id"] for event in processed)),
        "ok": bool(expected) and not (missing or unexpected or invalid or gaps),
    }


def verify():
    # Stop producers and drain consumers for a final check: this spans Kafka + SQLite.
    dlt = read_dlt()
    db = sink.connect()
    try:
        db.execute("BEGIN")
        expected = [json.loads(row[0]) for row in db.execute("SELECT body FROM generated")]
        processed = [dict(row) for row in db.execute("SELECT * FROM processed ORDER BY write_id")]
        duplicates = db.execute("SELECT value FROM counters WHERE name='duplicates'").fetchone()[0]
        unacknowledged = db.execute("SELECT COUNT(*) FROM generated WHERE acknowledged=0").fetchone()[0]
        result = analyze(expected, processed, dlt, duplicates)
        result["unacknowledged"] = unacknowledged
        result["ok"] = result["ok"] and unacknowledged == 0
        return result
    finally:
        db.close()


def main():
    print(f"{os.environ['GITHUB_LOGIN']} {now()}", flush=True)
    parser = argparse.ArgumentParser()
    parser.add_argument("--wait", type=float, default=0, help="wait for drain, seconds")
    parser.add_argument("--require-order", action="store_true")
    args = parser.parse_args()
    deadline = time.monotonic() + args.wait
    while True:
        result = verify()
        if result["ok"] or time.monotonic() >= deadline:
            break
        time.sleep(2)
    print(json.dumps(result, indent=2, ensure_ascii=False))
    raise SystemExit(0 if result["ok"] and not (args.require_order and result["order_violations"]) else 1)


if __name__ == "__main__":
    main()
