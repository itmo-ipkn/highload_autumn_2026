import json
import logging
import os
import random
import signal
import sys
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import KafkaException, Producer

LOG = logging.getLogger("producer")

TOPIC_EVENTS = "events"
EVENT_TYPES = ("page_view", "add_to_cart", "purchase")

running = True


def _shutdown(signum, frame):
    global running
    LOG.info("signal %s received, stopping (buffered sends will flush)", signum)
    running = False


def env(name, default=None):
    value = os.environ.get(name, default)
    if value is None or value == "":
        raise RuntimeError(f"missing env {name}")
    return value


def env_int(name, default):
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    return int(raw)


def env_float(name, default):
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    return float(raw)


def owned_user_ids(producer_id, producer_count, users_per_producer):
    if producer_id < 0 or producer_id >= producer_count:
        raise ValueError(f"PRODUCER_ID={producer_id} must be in 0..{producer_count - 1}")
    return [f"user-p{producer_id}-{i}" for i in range(users_per_producer)]


def build_event(user_id, seq, *, poison_prob):
    payload = {
        "producer_id": os.environ.get("PRODUCER_ID"),
    }
    if random.random() < poison_prob:
        payload["_poison"] = True

    return {
        "event_id": str(uuid.uuid4()),
        "user_id": user_id,
        "type": random.choice(EVENT_TYPES),
        "seq": seq,
        "produced_at": datetime.now(timezone.utc).isoformat(),
        "payload": payload,
    }


def message_key(user_id, key_mode):
    if key_mode == "none":
        return None
    if key_mode == "user_id":
        return user_id.encode("utf-8")
    raise ValueError(f"unknown KEY_MODE={key_mode!r}, expected user_id or none")


def make_producer(bootstrap):
    return Producer(
        {
            "bootstrap.servers": bootstrap,
            "acks": "all",
            "enable.idempotence": True,
            "linger.ms": 5,
            "message.timeout.ms": 120_000,
        }
    )


def delivery_report(err, msg):
    if err is not None:
        LOG.error("send failed: %s", err)


def main() -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)

    bootstrap = env("KAFKA_BOOTSTRAP_SERVERS")
    producer_id = env_int("PRODUCER_ID", -1)
    if producer_id < 0:
        raise RuntimeError("missing env PRODUCER_ID")

    producer_count = env_int("PRODUCER_COUNT", 3)
    users_per_producer = env_int("USERS_PER_PRODUCER", 10)
    interval_ms = env_int("INTERVAL_MS", 100)
    poison_prob = env_float("POISON_PROB", 0.01)
    key_mode = os.environ.get("KEY_MODE", "user_id").strip().lower()

    user_ids = owned_user_ids(producer_id, producer_count, users_per_producer)
    seq_by_user = {uid: 0 for uid in user_ids}
    producer = make_producer(bootstrap)

    LOG.info(
        "producer_id=%s users=%s key_mode=%s poison_prob=%s topic=%s",
        producer_id,
        len(user_ids),
        key_mode,
        poison_prob,
        TOPIC_EVENTS,
    )

    user_index = 0
    try:
        while running:
            user_id = user_ids[user_index % len(user_ids)]
            user_index += 1

            seq_by_user[user_id] += 1
            event = build_event(user_id, seq_by_user[user_id], poison_prob=poison_prob)
            value = json.dumps(event).encode("utf-8")
            key = message_key(user_id, key_mode)

            while running:
                try:
                    producer.produce(
                        TOPIC_EVENTS,
                        key=key,
                        value=value,
                        callback=delivery_report,
                    )
                    break
                except BufferError:
                    producer.poll(0.1)

            producer.poll(0)

            if interval_ms > 0:
                time.sleep(interval_ms / 1000.0)

    except KafkaException as exc:
        LOG.error("kafka error: %s", exc)
        return 1
    finally:
        LOG.info("flushing producer")
        remaining = producer.flush(30)
        if remaining > 0:
            LOG.error("%s message(s) still in queue after flush", remaining)
        else:
            LOG.info("all buffered messages delivered")

    return 0


if __name__ == "__main__":
    sys.exit(main())
