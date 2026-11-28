import json
import logging as log
import os
import random
import sys
import time
from datetime import datetime, timezone
from itertools import product
from uuid import uuid4

from confluent_kafka import Producer

from common import EVENTS, TYPES, Shutdown, configure_logging, producer_config, series_size, users


def main():
    configure_logging()
    shutdown = Shutdown()
    pod = int(os.environ["POD_ID"])
    key_mode = os.getenv("KEY_MODE", "user_id")
    rate = float(os.getenv("RATE", "40"))
    if key_mode not in ("user_id", "none") or rate <= 0:
        raise ValueError("KEY_MODE must be user_id or none and RATE must be positive")
    rng = random.Random(pod)
    producer = Producer(producer_config(f"producer-{pod}"))
    pod_users = users(pod)
    sent = confirmed = failed = 0

    def delivered(error, message):
        nonlocal confirmed, failed
        if error is not None:
            failed += 1
            event_id = json.loads(message.value())["event_id"]
            log.error("delivery failed event_id=%s error=%s", event_id, error)
        else:
            confirmed += 1

    deadline = time.monotonic()
    report_at = deadline + 2
    for seq, user in product(range(1, series_size() + 1), pod_users):
        while time.monotonic() < deadline and not shutdown.requested:
            producer.poll(min(0.1, max(0, deadline - time.monotonic())))
        if shutdown.requested:
            break
        event = {
            "event_id": str(uuid4()),
            "user_id": user,
            "seq": seq,
            "type": rng.choice(TYPES),
            "produced_at": datetime.now(timezone.utc).isoformat(),
            "payload": {"poison": rng.random() < 0.02},
        }
        value = json.dumps(event).encode()
        while not shutdown.requested:
            try:
                producer.produce(
                    EVENTS, value, key=user if key_mode == "user_id" else None,
                    on_delivery=delivered,
                )
                sent += 1
                break
            except BufferError:
                producer.poll(0.1)
        producer.poll(0)
        deadline = max(deadline + 1 / rate, time.monotonic())
        if time.monotonic() >= report_at:
            log.info("sent=%d confirmed=%d failed=%d", sent, confirmed, failed)
            report_at = time.monotonic() + 2
    unsent = producer.flush(120)
    log.info("finished sent=%d confirmed=%d failed=%d pending=%d", sent, confirmed, failed, unsent)
    return int(bool(failed or unsent))


if __name__ == "__main__":
    sys.exit(main())
