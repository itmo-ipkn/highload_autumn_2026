import logging
import os
import signal
from datetime import datetime

EVENTS = "events"
DLT = "events.dlt"
GROUP = "events-processor"
PODS = (1, 2, 3)
TYPES = ("page_view", "add_to_cart", "purchase")
BOOTSTRAP = os.getenv("BOOTSTRAP_SERVERS", "localhost:19092,localhost:19093,localhost:19094")
SINK = os.getenv("SINK_PATH", "events.sqlite")


def now():
    return datetime.now().astimezone().isoformat(timespec="milliseconds")


def users(pod):
    count = int(os.getenv("USERS_PER_PRODUCER", "4"))
    if count < 1:
        raise ValueError("USERS_PER_PRODUCER must be positive")
    return [f"user-{pod}-{index}" for index in range(1, count + 1)]


def series_size():
    size = int(os.getenv("EVENTS_PER_USER", "300"))
    if size < 1:
        raise ValueError("EVENTS_PER_USER must be positive")
    return size


def producer_config(client_id):
    return {
        "bootstrap.servers": BOOTSTRAP,
        "client.id": client_id,
        "acks": "all",
        "enable.idempotence": True,
        "message.timeout.ms": 120_000,
    }


def configure_logging():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")


class Shutdown:
    requested = False

    def __init__(self):
        signal.signal(signal.SIGTERM, self.request)
        signal.signal(signal.SIGINT, self.request)

    def request(self, *_):
        self.requested = True
