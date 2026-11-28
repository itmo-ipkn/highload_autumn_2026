import json
import logging as log
import os
import sqlite3
import time

from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition

from common import BOOTSTRAP, DLT, EVENTS, GROUP, SINK, Shutdown, configure_logging, producer_config


class PoisonEvent(Exception):
    pass

def open_sink(path):
    db = sqlite3.connect(path, timeout=15)
    deadline = time.monotonic() + 15
    try:
        while True:
            try:
                db.execute("PRAGMA journal_mode=WAL").fetchone()
                break
            except sqlite3.OperationalError as error:
                if ((error.sqlite_errorcode & 0xff) not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)
                        or time.monotonic() >= deadline):
                    raise
                time.sleep(0.05)
        db.executescript("""
            CREATE TABLE IF NOT EXISTS events (
                id INTEGER PRIMARY KEY,
                event_id TEXT NOT NULL UNIQUE,
                user_id TEXT NOT NULL,
                seq INTEGER NOT NULL,
                pod INTEGER NOT NULL,
                topic TEXT NOT NULL,
                partition INTEGER NOT NULL,
                offset INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS counters (
                name TEXT PRIMARY KEY,
                value INTEGER NOT NULL
            );
            INSERT OR IGNORE INTO counters VALUES ('duplicates', 0);
        """)
    except Exception:
        db.close()
        raise
    return db


def record(db, event, pod, topic, partition, offset):
    with db:
        inserted = db.execute("""
            INSERT INTO events (event_id, user_id, seq, pod, topic, partition, offset)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(event_id) DO NOTHING
        """, (event["event_id"], event["user_id"], event["seq"], pod, topic, partition, offset))
        if not inserted.rowcount:
            db.execute("UPDATE counters SET value = value + 1 WHERE name = 'duplicates'")
    return bool(inserted.rowcount)


def process(db, event, pod, message, delay):
    time.sleep(delay)
    if event["payload"].get("poison"):
        raise PoisonEvent("payload.poison=true")
    if not record(db, event, pod, message.topic(), message.partition(), message.offset()):
        log.info("duplicate event_id=%s partition=%d offset=%d",
                 event["event_id"], message.partition(), message.offset())


def send_to_dlt(producer, message, reason):
    delivery = []

    def delivered(error, _message):
        delivery.append(error)

    producer.produce(
        DLT, message.value(), key=message.key(),
        headers={
            "error": reason,
            "original_topic": message.topic(),
            "original_partition": str(message.partition()),
            "original_offset": str(message.offset()),
        },
        on_delivery=delivered,
    )
    if producer.flush(121) or not delivery or delivery[0] is not None:
        raise RuntimeError(f"DLT delivery failed: {delivery}")
    log.info("DLT acknowledged partition=%d offset=%d", message.partition(), message.offset())


def process_with_retry(db, dlt, pod, message, delay):
    event = json.loads(message.value())
    for attempt in range(1, 4):
        try:
            process(db, event, pod, message, delay)
            return
        except PoisonEvent as error:
            log.warning("poison partition=%d offset=%d attempt=%d/3",
                        message.partition(), message.offset(), attempt)
            if attempt == 3:
                send_to_dlt(dlt, message, str(error))


class Offsets:
    def __init__(self):
        self.pending = {}
        self.first_reads = set()

    def assign(self, _consumer, partitions):
        self.first_reads.update(tp.partition for tp in partitions)
        log.info("assigned partitions=%s", [tp.partition for tp in partitions])

    def commit(self, consumer, partitions=None):
        selected = self.pending.keys() if partitions is None else partitions
        offsets = [
            TopicPartition(EVENTS, partition, self.pending[partition])
            for partition in selected if partition in self.pending
        ]
        if not offsets:
            return
        try:
            for tp in consumer.commit(offsets=offsets, asynchronous=False):
                if tp.error:
                    log.warning("commit failed partition=%d next_offset=%d error=%s",
                                tp.partition, tp.offset, tp.error)
                else:
                    self.pending.pop(tp.partition, None)
                    log.info("committed partition=%d next_offset=%d", tp.partition, tp.offset)
        except KafkaException as error:
            log.warning("commit failed: %s", error)

    def revoke(self, consumer, partitions):
        ids = [tp.partition for tp in partitions]
        log.info("revoked partitions=%s", ids)
        self.commit(consumer, ids)
        self.discard(ids)

    def lost(self, _consumer, partitions):
        ids = [tp.partition for tp in partitions]
        log.warning("lost partitions=%s", ids)
        self.discard(ids)

    def discard(self, partitions):
        for partition in partitions:
            self.pending.pop(partition, None)
            self.first_reads.discard(partition)


def main():
    configure_logging()
    shutdown = Shutdown()
    pod = int(os.environ["POD_ID"])
    delay = float(os.getenv("PROCESSING_DELAY_MS", "30")) / 1000
    interval = float(os.getenv("COMMIT_INTERVAL", "3"))
    if delay < 0 or interval <= 0:
        raise ValueError("processing delay must be nonnegative and commit interval positive")
    dlt = Producer(producer_config(f"dlt-{pod}"))
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "client.id": f"consumer-{pod}",
        "group.id": GROUP,
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "auto.offset.reset": "earliest",
        "session.timeout.ms": 6000,
    })
    offsets = Offsets()
    next_commit = time.monotonic() + interval
    db = open_sink(SINK)
    try:
        consumer.subscribe([EVENTS], on_assign=offsets.assign,
                           on_revoke=offsets.revoke, on_lost=offsets.lost)
        while not shutdown.requested:
            message = consumer.poll(0.25)
            if message is not None:
                if message.error():
                    if message.error().fatal():
                        raise KafkaException(message.error())
                    log.warning("poll: %s", message.error())
                    continue
                partition = message.partition()
                if partition in offsets.first_reads:
                    offsets.first_reads.remove(partition)
                    log.info("first read partition=%d offset=%d", partition, message.offset())
                process_with_retry(db, dlt, pod, message, delay)
                offsets.pending[partition] = message.offset() + 1
            if time.monotonic() >= next_commit:
                offsets.commit(consumer)
                next_commit = time.monotonic() + interval
    finally:
        offsets.commit(consumer)
        consumer.close()
        db.close()


if __name__ == "__main__":
    main()
