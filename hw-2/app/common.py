import json
import logging
import os
import signal
from datetime import datetime, timezone

from confluent_kafka import Producer


def now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def setup_logging():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")


def bootstrap():
    return os.getenv("KAFKA_BOOTSTRAP", "localhost:19092,localhost:29092,localhost:39092")


class Stop:
    def __init__(self):
        self.requested = False
        signal.signal(signal.SIGTERM, self.stop)
        signal.signal(signal.SIGINT, self.stop)

    def stop(self, *_):
        self.requested = True
        logging.info("SIGTERM/SIGINT: finishing current event and flushing")


def make_producer():
    return Producer({
        "bootstrap.servers": bootstrap(),
        "enable.idempotence": True,
        "acks": "all",
        "delivery.timeout.ms": 30000,
        "request.timeout.ms": 5000,
        "retry.backoff.ms": 500,
        # Null keys must exercise partition parallelism even in a short demo.
        "sticky.partitioning.linger.ms": 0,
        "error_cb": lambda error: logging.warning("kafka: %s", error),
    })


def deliver(producer, topic, event, key=None, headers=None):
    result = []
    producer.produce(
        topic, value=json.dumps(event).encode(), key=key, headers=headers,
        on_delivery=lambda error, message: result.append((error, message)),
    )
    while not result:
        producer.poll(0.1)
    error, message = result[0]
    if error:
        raise RuntimeError(str(error))
    return message


def flush(producer):
    remaining = producer.flush(35)
    if remaining:
        raise RuntimeError(f"{remaining} messages remain undelivered")
