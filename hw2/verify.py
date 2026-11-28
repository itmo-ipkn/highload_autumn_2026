import json
import os
import sqlite3
import time
from collections import defaultdict
from contextlib import closing
from pathlib import Path
from uuid import uuid4

from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition

from common import BOOTSTRAP, DLT, EVENTS, GROUP, PODS, SINK, now, series_size, users


def snapshot(client, topic):
    metadata = client.list_topics(timeout=5).topics[topic]
    if metadata.error:
        raise KafkaException(metadata.error)
    return {
        partition: client.get_watermark_offsets(TopicPartition(topic, partition), timeout=5)
        for partition in sorted(metadata.partitions)
    }


def wait_for_drain(client, timeout):
    deadline = time.monotonic() + timeout
    expected_count = sum(len(users(pod)) for pod in PODS) * series_size()
    status = "Kafka unavailable"
    while time.monotonic() < deadline:
        try:
            bounds = snapshot(client, EVENTS)
            committed = client.committed([TopicPartition(EVENTS, p) for p in bounds], timeout=5)
            lag = sum(bounds[tp.partition][1] - max(tp.offset, 0) for tp in committed)
            published = sum(high - low for low, high in bounds.values())
            status = f"published={published}/{expected_count} lag={lag}"
            if published >= expected_count and lag == 0 and all(not tp.error for tp in committed):
                return status
        except (KafkaException, KeyError) as error:
            status = str(error)
        time.sleep(0.5)
    raise TimeoutError(status)


def read_dlt(client, timeout):
    bounds = snapshot(client, DLT)
    ends = {p: high for p, (low, high) in bounds.items() if low < high}
    client.assign([TopicPartition(DLT, p, bounds[p][0]) for p in ends])
    deadline = time.monotonic() + timeout
    while ends:
        if time.monotonic() >= deadline:
            raise TimeoutError(f"DLT snapshot incomplete: {ends}")
        message = client.poll(0.5)
        if message is None:
            continue
        error = message.error()
        if error and error.code() != KafkaError._PARTITION_EOF:
            raise KafkaException(error)
        partition = message.partition()
        if partition not in ends:
            continue
        end = ends[partition]
        offset = message.offset()
        if error:
            if offset >= end:
                del ends[partition]
            continue
        if offset < end:
            yield message
        if offset >= end - 1:
            del ends[partition]


def dead_letters(client, timeout):
    entries = set()
    errors = []
    repeats = 0
    for message in read_dlt(client, timeout):
        try:
            event = json.loads(message.value())
            headers = dict(message.headers() or [])
            topic = headers["original_topic"].decode()
            partition = int(headers["original_partition"])
            offset = int(headers["original_offset"])
            if (topic != EVENTS or partition not in range(3) or offset < 0
                    or not headers["error"].strip() or event["payload"]["poison"] is not True):
                raise ValueError("invalid DLT payload or headers")
            row = (event["user_id"], event["seq"], event["event_id"], topic, partition, offset)
            if row in entries:
                repeats += 1
            entries.add(row)
        except (ValueError, TypeError, KeyError, AttributeError) as error:
            errors.append(f"DLT {message.partition()}@{message.offset()}: {error}")
    return entries, repeats, errors


def out_of_order(sequence):
    highest = 0
    count = 0
    for seq in sequence:
        if seq < highest:
            count += 1
        highest = max(highest, seq)
    return count


def summarize(sink_rows, dlt_rows, expected):
    order = defaultdict(list)
    records = defaultdict(set)
    partitions = defaultdict(set)
    dlt_count = defaultdict(int)
    sink_ids = {row[2] for row in sink_rows}
    errors = []
    for user, seq, event_id, topic, partition, offset in sink_rows:
        order[user].append(seq)
        records[user, seq].add((event_id, topic, partition, offset))
        partitions[user].add(partition)
    for user, seq, event_id, topic, partition, offset in dlt_rows:
        dlt_count[user] += 1
        records[user, seq].add((event_id, topic, partition, offset))
        partitions[user].add(partition)
        if event_id in sink_ids:
            errors.append(f"{user} seq={seq}: present in sink and DLT")

    found = defaultdict(set)
    for (user, seq), origins in records.items():
        found[user].add(seq)
        if len(origins) != 1:
            errors.append(f"{user} seq={seq}: conflicting records")
    results = {}
    for user in sorted(found.keys() | expected.keys()):
        wanted = set(range(1, expected.get(user, 0) + 1))
        results[user] = (
            len(order[user]), dlt_count[user], sorted(wanted - found[user]),
            sorted(found[user] - wanted), out_of_order(order[user]), sorted(partitions[user]),
        )
    return results, errors


def main():
    login = os.getenv("GITHUB_LOGIN") or "(GITHUB_LOGIN unset)"
    print(f"{login} {now()}", flush=True)
    timeout = 180
    config = {"bootstrap.servers": BOOTSTRAP, "enable.auto.commit": False,
              "enable.auto.offset.store": False}
    try:
        with closing(Consumer({**config, "group.id": GROUP})) as offsets:
            print(wait_for_drain(offsets, timeout))
        with closing(sqlite3.connect(Path(SINK).resolve().as_uri() + "?mode=ro", uri=True)) as db:
            with db:
                db.execute("BEGIN")
                sink = db.execute("""
                    SELECT user_id, seq, event_id, topic, partition, offset FROM events ORDER BY id
                """).fetchall()
                duplicates = db.execute("SELECT value FROM counters WHERE name='duplicates'").fetchone()[0]
        with closing(Consumer({**config, "group.id": f"verify-{uuid4()}",
                               "enable.partition.eof": True})) as reader:
            dlt, dlt_repeats, dlt_errors = dead_letters(reader, timeout)
    except (KafkaException, KeyError, TimeoutError, sqlite3.Error) as error:
        print(f"FAIL {error}")
        return 1

    expected = {user: series_size() for pod in PODS for user in users(pod)}
    results, errors = summarize(sink, dlt, expected)
    missing_total = extra_total = unordered_total = 0
    for user, (stored, dead, missing, extra, unordered, partitions) in results.items():
        missing_total += len(missing)
        extra_total += len(extra)
        unordered_total += unordered
        print(f"{user} sink={stored} dlt={dead} missing={len(missing)} extra={len(extra)} "
              f"out_of_order={unordered} partitions={partitions}")
        if missing or extra:
            print(f"  missing_seq={missing[:20]} extra_seq={extra[:20]}")
    for error in errors + dlt_errors:
        print(f"ERROR {error}")
    print(f"sink={len(sink)} dlt={len(dlt)} dlt_repeats={dlt_repeats} "
          f"duplicates={duplicates} missing={missing_total} extra={extra_total} "
          f"out_of_order={unordered_total}")
    failed = bool(missing_total or extra_total or errors or dlt_errors)
    print("FAIL" if failed else "OK")
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
