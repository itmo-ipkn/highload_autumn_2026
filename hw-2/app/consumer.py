import json
import logging
import os
import time

from confluent_kafka import Consumer, KafkaException, TopicPartition

from . import sink
from .common import Stop, bootstrap, deliver, flush, make_producer, setup_logging


class PoisonEvent(ValueError):
    pass


def process(event, delay):
    time.sleep(delay)
    if event["payload"].get("poison"):
        raise PoisonEvent("payload.poison=true")


def handle(db, dlt, message, pod, delay):
    event = json.loads(message.value())
    for attempt in range(1, 4):
        try:
            process(event, delay)
            break
        except PoisonEvent as error:
            logging.warning("poison attempt=%s event=%s error=%s", attempt, event["event_id"], error)
            if attempt == 3:
                deliver(dlt, "events.dlt", event, key=message.key(), headers={
                    "error": str(error).encode(),
                    "source-topic": message.topic().encode(),
                    "source-partition": str(message.partition()).encode(),
                    "source-offset": str(message.offset()).encode(),
                })
                return
    inserted = sink.save(db, event, pod, message.topic(), message.partition(), message.offset())
    logging.info("sink user=%s seq=%s partition=%s offset=%s inserted=%s",
                 event["user_id"], event["seq"], message.partition(), message.offset(), inserted)


class Offsets:
    def __init__(self):
        self.pending = {}

    def processed(self, message):
        self.pending[(message.topic(), message.partition())] = message.offset() + 1

    def commit(self, consumer, partitions=None):
        keys = set(self.pending) if partitions is None else {(p.topic, p.partition) for p in partitions}
        offsets = [TopicPartition(t, p, self.pending[(t, p)]) for t, p in keys if (t, p) in self.pending]
        if not offsets:
            return
        result = consumer.commit(offsets=offsets, asynchronous=False)
        errors = [p for p in result if p.error]
        if errors:
            raise RuntimeError(f"offset commit errors: {errors}")
        logging.info("committed %s", [(p.partition, p.offset) for p in offsets])
        for p in offsets:
            self.pending.pop((p.topic, p.partition), None)

    def revoke(self, consumer, partitions):
        logging.info("revoke %s", partitions)
        try:
            self.commit(consumer, partitions)
        except (KafkaException, RuntimeError):
            logging.exception("revoke commit failed; replay will be deduplicated")
        finally:
            self.lost(consumer, partitions)

    def lost(self, consumer, partitions):
        for p in partitions:
            self.pending.pop((p.topic, p.partition), None)


def assigned(consumer, partitions):
    committed = consumer.committed(partitions, timeout=10)
    logging.info("assign resume_from=%s", [(p.partition, p.offset) for p in committed])


def run(consumer, offsets, db, dlt, stop, pod, delay):
    batch = int(os.getenv("COMMIT_EVERY", "20"))
    completed = 0
    last_commit = time.monotonic()
    while not stop.requested:
        message = consumer.poll(0.5)
        if message is not None:
            if message.error():
                logging.warning("poll: %s", message.error())
                continue
            handle(db, dlt, message, pod, delay)
            offsets.processed(message)
            completed += 1
        if completed >= batch or time.monotonic() - last_commit >= 2:
            try:
                offsets.commit(consumer)
            except KafkaException:
                logging.exception("commit failed; keep processed offsets for retry")
            else:
                completed = 0
                last_commit = time.monotonic()


def main():
    setup_logging()
    stop = Stop()
    offsets = Offsets()
    pod = os.environ["POD_ID"]
    delay = float(os.getenv("PROCESSING_DELAY_MS", "30")) / 1000
    consumer = Consumer({
        "bootstrap.servers": bootstrap(), "group.id": "events-processor",
        "client.id": f"consumer-{pod}", "enable.auto.commit": False,
        "enable.auto.offset.store": False, "auto.offset.reset": "earliest",
        "session.timeout.ms": 6000, "heartbeat.interval.ms": 2000,
        "max.poll.interval.ms": 120000, "partition.assignment.strategy": "range",
    })
    dlt = make_producer()
    db = sink.connect()
    consumer.subscribe(["events"], on_assign=assigned, on_revoke=offsets.revoke, on_lost=offsets.lost)
    try:
        run(consumer, offsets, db, dlt, stop, pod, delay)
    finally:
        try:
            offsets.commit(consumer)
        finally:
            consumer.close()
            flush(dlt)
            db.close()


if __name__ == "__main__":
    main()
