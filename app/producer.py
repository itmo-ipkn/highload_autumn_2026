import json
import logging
import math
import os
import random
import signal
import time
from collections import Counter
from datetime import datetime, timezone
from uuid import uuid4

from confluent_kafka import Producer


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    pod = os.environ["PRODUCER_ID"]
    topic = os.environ["EVENTS_TOPIC"]
    mode = os.environ["KEY_MODE"]
    rate = float(os.environ["EVENTS_PER_SECOND"])
    poison_rate = float(os.environ["POISON_RATE"])
    if mode not in ("user_id", "none"):
        raise ValueError("KEY_MODE must be user_id or none")
    if not math.isfinite(rate) or rate <= 0 or not 0 <= poison_rate <= 1:
        raise ValueError("Expected EVENTS_PER_SECOND > 0 and 0 <= POISON_RATE <= 1")

    stopping = False
    delivered = failed = 0

    def stop(signum, frame):
        nonlocal stopping
        stopping = True

    def on_delivery(error, message):
        nonlocal delivered, failed
        if error:
            failed += 1
            logging.error("Delivery failed event_id=%s error=%s",
                          json.loads(message.value())["event_id"], error)
        else:
            delivered += 1

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    producer = Producer({
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        "client.id": f"producer-{pod}",
        "acks": "all",
        "enable.idempotence": True,
        "message.timeout.ms": 120000,
        "error_cb": lambda error: logging.error("Kafka: %s", error),
    })
    users = [str(uuid4()) for _ in range(10)]
    sequences = Counter()
    logging.info("producer=%s users=%d rate=%s key_mode=%s", pod, len(users), rate, mode)
    next_send = time.monotonic()
    try:
        while not stopping and not failed:
            remaining = next_send - time.monotonic()
            if remaining > 0:
                producer.poll(min(remaining, 0.1))
                continue
            user = random.choice(users)
            event = {
                "event_id": str(uuid4()),
                "user_id": user,
                "type": random.choice(("page_view", "add_to_cart", "purchase")),
                "seq": sequences[user] + 1,
                "produced_at": datetime.now(timezone.utc).isoformat(),
                "payload": {"product_id": random.randint(1, 1000),
                            "poison": random.random() < poison_rate},
            }
            try:
                producer.produce(topic, key=user if mode == "user_id" else None,
                                 headers={"producer-id": pod},
                                 value=json.dumps(event), on_delivery=on_delivery)
            except BufferError:
                logging.warning("Producer queue full, waiting for delivery")
                producer.poll(0.5)
                continue
            sequences[user] += 1
            next_send = max(next_send + 1 / rate, time.monotonic())
            producer.poll(0)
    finally:
        pending = producer.flush(125)
        logging.info("queued=%d delivered=%d failed=%d pending=%d",
                     sequences.total(), delivered, failed, pending)
    if failed or pending:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
