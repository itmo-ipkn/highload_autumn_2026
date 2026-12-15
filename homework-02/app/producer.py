import json
import logging
import os
import random
import signal
import threading
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer

from app.config import KAFKA_BOOTSTRAP_SERVERS

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger("producer")


def delivery_report(error, message):
    if error is not None:
        logger.error(
            "Delivery failed topic=%s partition=%s key=%r error=%s",
            message.topic(),
            message.partition(),
            message.key(),
            error,
        )


def main():
    producer_index = int(os.getenv("PRODUCER_INDEX", "1"))
    producer_count = int(os.getenv("PRODUCER_COUNT", "3"))
    user_count = int(os.getenv("USER_COUNT", "300"))
    rate = float(os.getenv("PRODUCER_RATE_PER_SEC", "10"))
    poison_rate = float(os.getenv("POISON_RATE", "0.02"))
    key_mode = os.getenv("KEY_MODE", "user_id")

    if not 1 <= producer_index <= producer_count:
        raise ValueError("PRODUCER_INDEX must be between 1 and PRODUCER_COUNT")
    if user_count % producer_count:
        raise ValueError("USER_COUNT must be divisible by PRODUCER_COUNT")
    if rate <= 0 or not 0 <= poison_rate <= 1:
        raise ValueError("Invalid producer rate or poison rate")
    if key_mode not in {"user_id", "none"}:
        raise ValueError("KEY_MODE must be user_id or none")

    users_per_producer = user_count // producer_count
    first_user = (producer_index - 1) * users_per_producer
    users = [
        f"user-{index:06d}"
        for index in range(first_user, first_user + users_per_producer)
    ]
    sequences = {user_id: 1 for user_id in users}
    stopping = threading.Event()

    def stop(*_):
        stopping.set()

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    producer = Producer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "acks": "all",
            "enable.idempotence": True,
            "linger.ms": 20,
            "client.id": f"producer-{producer_index}",
        }
    )
    logger.info(
        "Started producer=%s users=%s..%s key_mode=%s",
        producer_index,
        users[0],
        users[-1],
        key_mode,
    )

    try:
        while not stopping.is_set():
            user_id = random.choice(users)
            seq = sequences[user_id]
            poison = random.random() < poison_rate
            event = {
                "event_id": str(uuid.uuid4()),
                "user_id": user_id,
                "type": random.choice(["page_view", "add_to_cart", "purchase"]),
                "seq": seq,
                "produced_at": datetime.now(timezone.utc).isoformat(),
                "payload": {
                    "poison": poison,
                    "page": f"/page/{random.randrange(20)}",
                },
            }
            value = json.dumps(event, separators=(",", ":")).encode()
            key = user_id.encode() if key_mode == "user_id" else None

            while not stopping.is_set():
                try:
                    producer.produce(
                        "events",
                        key=key,
                        value=value,
                        on_delivery=delivery_report,
                    )
                    break
                except BufferError:
                    producer.poll(0.5)

            producer.poll(0)
            sequences[user_id] += 1
            stopping.wait(1 / rate)
    finally:
        remaining = producer.flush(60)
        if remaining:
            logger.error("Stopped with %s undelivered messages", remaining)
        else:
            logger.info("All buffered messages delivered")


if __name__ == "__main__":
    main()
