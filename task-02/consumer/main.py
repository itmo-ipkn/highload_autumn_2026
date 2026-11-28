import json
import logging
import os
import signal
import socket
import sys
import time
import uuid

import psycopg2
from confluent_kafka import Consumer, KafkaError, KafkaException, Producer

LOG = logging.getLogger("consumer")

TOPIC_EVENTS = "events"
TOPIC_DLT = "events.dlt"
GROUP_ID = "events-processor"
MAX_ATTEMPTS = 3
RETRY_SLEEP_SEC = 0.5

running = True


def _shutdown(signum, frame):
    global running
    LOG.info("signal %s received, shutting down", signum)
    running = False


def env(name, default=None):
    val = os.environ.get(name, default)
    if val is None or val == "":
        raise RuntimeError(f"missing env {name}")
    return val


class MessageProcessingError(Exception):
    def __init__(self, message, *, poison=False):
        super().__init__(message)
        self.poison = poison


def decode_event(raw):
    if raw is None:
        raise MessageProcessingError("empty message value", poison=True)
    try:
        data = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise MessageProcessingError(f"invalid JSON: {exc}", poison=True) from exc
    if not isinstance(data, dict):
        raise MessageProcessingError("event must be a JSON object", poison=True)

    for key in ("event_id", "user_id", "type", "seq", "produced_at"):
        if key not in data:
            raise MessageProcessingError(f"missing field {key}", poison=True)

    return data


def is_poison(event):
    payload = event.get("payload")
    return isinstance(payload, dict) and payload.get("_poison") is True


def parse_event(raw):
    data = decode_event(raw)
    if is_poison(data):
        raise MessageProcessingError("poison flag in payload", poison=True)

    try:
        uuid.UUID(str(data["event_id"]))
    except ValueError as exc:
        raise MessageProcessingError(f"invalid event_id: {exc}", poison=True) from exc

    return data


def insert_sink(
    conn,
    event,
    *,
    consumer_id,
    topic,
    partition,
    offset,
):
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO sink (
                event_id, user_id, seq, consumer_id, topic, partition, "offset"
            ) VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (event_id) DO NOTHING
            """,
            (
                str(event["event_id"]),
                str(event["user_id"]),
                int(event["seq"]),
                consumer_id,
                topic,
                partition,
                offset,
            ),
        )
        inserted = cur.rowcount > 0
        if not inserted:
            cur.execute(
                """
                UPDATE dedup_stats SET count = count + 1 WHERE id = 'global'
                """
            )
        conn.commit()
        return inserted


def insert_dlt(
    conn,
    *,
    event_id,
    user_id,
    seq,
    raw,
    error,
) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO dlt (event_id, user_id, seq, raw, error)
            VALUES (%s, %s, %s, %s::jsonb, %s)
            ON CONFLICT (event_id) DO NOTHING
            """,
            (event_id, user_id, seq, json.dumps(raw), error),
        )
        conn.commit()


def publish_dlt(
    producer,
    *,
    key,
    envelope,
) -> None:
    def on_delivery(err, msg):
        if err is not None:
            LOG.error("DLT delivery failed: %s", err)

    producer.produce(
        TOPIC_DLT,
        key=key.encode("utf-8") if key else None,
        value=json.dumps(envelope).encode("utf-8"),
        callback=on_delivery,
    )
    producer.flush(30)


def handle_poison(
    conn,
    producer,
    *,
    raw_value,
    parsed,
    error,
    topic,
    partition,
    offset,
) -> None:
    if parsed is not None:
        event_id = str(parsed["event_id"])
        user_id = str(parsed["user_id"])
        seq = int(parsed["seq"])
        raw_obj = parsed
    else:
        event_id = str(uuid.uuid4())
        user_id = "unknown"
        seq = None
        raw_obj = {
            "raw_b64": (raw_value or b"").decode("utf-8", errors="replace"),
            "topic": topic,
            "partition": partition,
            "offset": offset,
        }

    envelope = {
        "event": raw_obj,
        "error": error,
        "source": {
            "topic": topic,
            "partition": partition,
            "offset": offset,
        },
    }
    publish_dlt(producer, key=user_id if user_id != "unknown" else None, envelope=envelope)
    insert_dlt(conn, event_id=event_id, user_id=user_id, seq=seq, raw=raw_obj, error=error)


def process_message(
    conn,
    event,
    *,
    consumer_id,
    topic,
    partition,
    offset,
) -> None:
    try:
        insert_sink(
            conn,
            event,
            consumer_id=consumer_id,
            topic=topic,
            partition=partition,
            offset=offset,
        )
    except psycopg2.Error as exc:
        conn.rollback()
        raise MessageProcessingError(f"database error: {exc}", poison=False) from exc


def main() -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)

    consumer_id = os.environ.get("CONSUMER_INSTANCE_ID", socket.gethostname())
    bootstrap = env("KAFKA_BOOTSTRAP_SERVERS")
    database_url = env("DATABASE_URL")

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": GROUP_ID,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            "partition.assignment.strategy": "cooperative-sticky",
        }
    )
    producer = Producer(
        {
            "bootstrap.servers": bootstrap,
            "acks": "all",
            "enable.idempotence": False,
        }
    )

    conn = psycopg2.connect(database_url)
    conn.autocommit = False

    consumer.subscribe([TOPIC_EVENTS])
    LOG.info("consumer %s subscribed to %s", consumer_id, TOPIC_EVENTS)

    try:
        while running:
            msg = consumer.poll(1.0)
            if msg is None:
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                LOG.error("kafka error: %s", msg.error())
                continue

            topic = msg.topic() or TOPIC_EVENTS
            partition = msg.partition()
            offset = msg.offset()
            raw = msg.value()

            parsed = None
            last_error = "unknown error"

            for attempt in range(1, MAX_ATTEMPTS + 1):
                try:
                    parsed = parse_event(raw)
                    process_message(
                        conn,
                        parsed,
                        consumer_id=consumer_id,
                        topic=topic,
                        partition=partition,
                        offset=offset,
                    )
                    consumer.commit(message=msg, asynchronous=False)
                    break
                except MessageProcessingError as exc:
                    last_error = str(exc)
                    LOG.warning(
                        "process attempt %s/%s failed partition=%s offset=%s: %s",
                        attempt,
                        MAX_ATTEMPTS,
                        partition,
                        offset,
                        exc,
                    )
                    if attempt < MAX_ATTEMPTS:
                        time.sleep(RETRY_SLEEP_SEC)
                        continue
                    
                    dlt_event = None
                    try:
                        dlt_event = decode_event(raw)
                    except MessageProcessingError:
                        dlt_event = None

                    handle_poison(
                        conn,
                        producer,
                        raw_value=raw,
                        parsed=dlt_event,
                        error=last_error,
                        topic=topic,
                        partition=partition,
                        offset=offset,
                    )
                    consumer.commit(message=msg, asynchronous=False)
                except KafkaException as exc:
                    LOG.error("kafka exception: %s", exc)
                    break
    finally:
        LOG.info("closing consumer")
        consumer.close()
        producer.flush(10)
        conn.close()

    return 0


if __name__ == "__main__":
    sys.exit(main())
