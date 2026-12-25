import json
import logging
import os
import signal
import time

from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition

from app import sink


COMMIT_BATCH_SIZE = 20
COMMIT_INTERVAL = 2.0


class PoisonEvent(Exception):
    pass


def publish_dlt(producer, msg, reason):
    errors = []

    def delivered(error, _):
        if error:
            errors.append(error)

    producer.produce(
        os.environ["DLT_TOPIC"], key=msg.key(), value=msg.value(),
        headers={
            "error": str(reason),
            "original-topic": msg.topic(),
            "original-partition": str(msg.partition()),
            "original-offset": str(msg.offset()),
        },
        on_delivery=delivered,
    )
    if producer.flush(35):
        raise TimeoutError("DLT delivery not confirmed")
    if errors:
        raise KafkaException(errors[0])


def process(db, dlt, msg, pod, delay):
    event = json.loads(msg.value())
    for attempt in range(1, 4):
        try:
            time.sleep(delay)
            if event["payload"].get("poison"):
                raise PoisonEvent("payload.poison=true")
            inserted = sink.save_event(
                db, event, consumer_id=pod, topic=msg.topic(),
                partition=msg.partition(), offset=msg.offset(),
            )
            if not inserted:
                logging.info("Duplicate event_id=%s", event["event_id"])
            return False
        except PoisonEvent as exc:
            logging.warning("event_id=%s attempt=%d/3 error=%s", event["event_id"], attempt, exc)
            if attempt == 3:
                publish_dlt(dlt, msg, exc)
                logging.info("DLT confirmed partition=%d offset=%d", msg.partition(), msg.offset())
                return True


def main():
    pod = int(os.environ["CONSUMER_ID"])
    logging.basicConfig(level=logging.INFO, format=f"%(asctime)s consumer-{pod} %(levelname)s %(message)s")
    delay = int(os.environ["PROCESSING_DELAY_MS"]) / 1000
    topic = os.environ["EVENTS_TOPIC"]
    common = {"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
              "client.id": f"consumer-{pod}"}
    dlt = Producer({**common, "acks": "all", "enable.idempotence": True,
                    "message.timeout.ms": 30000})
    consumer = Consumer({
        **common,
        "group.id": os.environ["CONSUMER_GROUP"],
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "session.timeout.ms": 10000,
    })
    stopping = False
    pending = {}
    batch_size = 0
    deadline = time.monotonic() + COMMIT_INTERVAL
    first = set()

    def stop(signum, frame):
        nonlocal stopping
        stopping = True

    def reset_batch():
        nonlocal batch_size, deadline
        pending.clear()
        batch_size = 0
        deadline = time.monotonic() + COMMIT_INTERVAL

    def commit():
        if not pending:
            return
        offsets = [TopicPartition(topic, p, n) for p, n in pending.items()]
        for result in consumer.commit(offsets=offsets, asynchronous=False):
            if result.error:
                raise KafkaException(result.error)
        logging.info("Committed next offsets %s", pending)
        reset_batch()

    def assigned(client, partitions):
        first.update(p.partition for p in partitions)
        logging.info("Assigned %s", partitions)

    def revoked(client, partitions):
        logging.info("Revoking %s", partitions)
        try:
            commit()
        except KafkaException:
            logging.exception("Commit failed during revoke, expect redelivery")
        finally:
            reset_batch()
            first.clear()

    def lost(client, partitions):
        logging.warning("Lost ownership of %s", partitions)
        reset_batch()
        first.clear()

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    try:
        with sink.connect() as db:
            consumer.subscribe([topic], on_assign=assigned, on_revoke=revoked, on_lost=lost)
            while not stopping:
                if pending and time.monotonic() >= deadline:
                    commit()
                timeout = max(0, deadline - time.monotonic()) if pending else 0.2
                msg = consumer.poll(min(0.2, timeout))
                sent_to_dlt = False
                if msg is not None:
                    if msg.error():
                        raise KafkaException(msg.error())
                    partition = msg.partition()
                    if partition in first:
                        logging.info("Starting partition=%d offset=%d", partition, msg.offset())
                        first.remove(partition)
                    sent_to_dlt = process(db, dlt, msg, pod, delay)
                    pending[partition] = msg.offset() + 1
                    batch_size += 1
                if sent_to_dlt or batch_size >= COMMIT_BATCH_SIZE:
                    commit()
            commit()
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
