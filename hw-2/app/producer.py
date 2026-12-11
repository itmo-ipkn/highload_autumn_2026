import json
import logging
import os
import random
import time
import uuid

from . import sink
from .common import Stop, deliver, flush, make_producer, now, setup_logging


def make_event(owner, index, users, rng):
    return {
        "event_id": str(uuid.uuid4()),
        "user_id": f"{owner}-u{index % users}",
        "type": rng.choice(["page_view", "add_to_cart", "purchase"]),
        "seq": index // users + 1,
        "produced_at": now(),
        "payload": {"poison": rng.random() < 0.02, "value": rng.randint(1, 100)},
    }


def send_event(producer, db, event, key_mode, stop):
    key = event["user_id"] if key_mode == "user_id" else None
    while True:
        try:
            message = deliver(producer, "events", event, key=key)
            break
        except RuntimeError:
            logging.exception("delivery failed event_id=%s; retrying same event", event["event_id"])
            if stop.requested:
                raise
            time.sleep(1)
    with db:
        db.execute("UPDATE generated SET acknowledged=1 WHERE event_id=?", (event["event_id"],))
    logging.info("delivered user=%s seq=%s partition=%s offset=%s", event["user_id"],
                 event["seq"], message.partition(), message.offset())


def main():
    setup_logging()
    stop = Stop()
    owner = f"{os.getenv('RUN_ID', 'lab')}-p{os.environ['POD_ID']}"
    key_mode = os.getenv("KEY_MODE", "user_id")
    if key_mode not in ("user_id", "none"):
        raise ValueError("KEY_MODE must be user_id or none")
    users = int(os.getenv("USERS_PER_PRODUCER", "5"))
    rate = float(os.getenv("RATE_PER_SECOND", "30"))
    count = int(os.getenv("EVENTS_PER_PRODUCER", "600"))
    if users <= 0 or rate <= 0 or count < 0:
        raise ValueError("users/rate must be positive; count must be nonnegative (0 = unlimited)")
    rng = random.Random(owner)
    producer = make_producer()
    db = sink.connect()
    try:
        pending = db.execute(
            "SELECT body FROM generated WHERE producer_id=? AND acknowledged=0 ORDER BY rowid",
            (owner,),
        ).fetchall()
        for row in pending:
            send_event(producer, db, json.loads(row["body"]), key_mode, stop)
        index = db.execute("SELECT COUNT(*) FROM generated WHERE producer_id=?", (owner,)).fetchone()[0]
        while not stop.requested and (count == 0 or index < count):
            started = time.monotonic()
            event = make_event(owner, index, users, rng)
            sink.remember(db, owner, event)
            send_event(producer, db, event, key_mode, stop)
            index += 1
            time.sleep(max(0, 1 / rate - (time.monotonic() - started)))
        logging.info("producer done owner=%s generated=%s", owner, index)
    finally:
        flush(producer)
        db.close()


if __name__ == "__main__":
    main()
