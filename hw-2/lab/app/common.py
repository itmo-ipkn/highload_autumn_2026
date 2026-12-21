"""Shared configuration and helpers for the Kafka lab services."""

import json
import logging
import os
import random
import signal
import sys
import uuid
from datetime import datetime, timezone

BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS", "kafka-1:9092,kafka-2:9092,kafka-3:9092"
)
EVENTS_TOPIC = os.getenv("EVENTS_TOPIC", "events")
DLT_TOPIC = os.getenv("DLT_TOPIC", "events.dlt")
CONSUMER_GROUP = os.getenv("CONSUMER_GROUP", "events-processor")
POSTGRES_DSN = os.getenv(
    "POSTGRES_DSN", "postgresql://lab2:lab2@postgres:5432/lab2"
)

EVENT_TYPES = ("page_view", "add_to_cart", "purchase")
EVENT_TYPE_WEIGHTS = (0.7, 0.2, 0.1)


def env_int(name, default):
    return int(os.getenv(name, str(default)))


def env_float(name, default):
    return float(os.getenv(name, str(default)))


def setup_logging(component):
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format=f"%(asctime)s %(levelname)-5s [{component}] %(message)s",
        stream=sys.stdout,
        force=True,
    )


def utc_now():
    return datetime.now(timezone.utc)


def utc_now_iso():
    return utc_now().isoformat()


def build_event(user_id, seq, poison_ratio):
    """Create one event with the schema required by the assignment."""
    event_type = random.choices(EVENT_TYPES, weights=EVENT_TYPE_WEIGHTS, k=1)[0]
    payload = {
        "path": f"/{event_type}",
        "price": round(random.uniform(1.0, 999.0), 2),
    }
    if random.random() < poison_ratio:
        # The consumer treats the poison marker as an always-failing handler.
        payload["poison"] = True
    return {
        "event_id": str(uuid.uuid4()),
        "user_id": user_id,
        "type": event_type,
        "seq": seq,
        "produced_at": utc_now_iso(),
        "payload": payload,
    }


def json_bytes(value):
    return json.dumps(value, separators=(",", ":")).encode()


class Shutdown:
    """Cooperative SIGTERM/SIGINT flag shared by the service loops."""

    def __init__(self):
        self.requested = False
        self._logger = logging.getLogger(__name__)

    def install(self):
        for sig in (signal.SIGTERM, signal.SIGINT):
            signal.signal(sig, self._handle)

    def _handle(self, signum, _frame):
        self._logger.warning(
            "received signal %s, starting graceful shutdown", signum
        )
        self.requested = True
