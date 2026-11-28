#!/usr/bin/env python3
"""Event consumer.

Guarantees implemented here:

* manual offset commits -- an offset is committed only after the event was
  successfully written to the Postgres sink (at-least-once delivery);
* idempotent sink writes by ``event_id`` plus a counter of discarded
  duplicates;
* poison events are retried ``MAX_POISON_ATTEMPTS`` times and then sent to
  ``events.dlt`` with the failure reason and original coordinates in the
  message headers, after which the offset is committed;
* offsets that were already processed are committed before a rebalance
  revokes the partitions.
"""

import json
import logging
import time

import psycopg
from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition

from common import (
    BOOTSTRAP_SERVERS,
    CONSUMER_GROUP,
    DLT_TOPIC,
    EVENTS_TOPIC,
    POSTGRES_DSN,
    Shutdown,
    env_int,
    setup_logging,
)


class PoisonEvent(RuntimeError):
    """Raised by the emulated handler for events marked as poison."""


class ConsumerApp:
    def __init__(self):
        self.consumer_id = env_int("CONSUMER_ID", 1)
        self.group = CONSUMER_GROUP
        self.delay_s = env_int("PROCESSING_DELAY_MS", 50) / 1000.0
        self.max_attempts = env_int("MAX_POISON_ATTEMPTS", 3)
        self.shutdown = Shutdown()

        self.processed = 0
        self.duplicates = 0
        self.dlt_sent = 0
        # Offsets of messages that were successfully written to the sink but
        # are not committed yet.  Batching commits keeps the offset-commit
        # overhead low while still guaranteeing "commit only after sink".
        # A kill between commits produces a small, visible burst of
        # duplicates, which is exactly the at-least-once behaviour we want.
        self.pending = {}
        self.since_commit = 0
        self.commit_batch = env_int("COMMIT_BATCH_SIZE", 10)

        self.consumer = Consumer(
            {
                "bootstrap.servers": BOOTSTRAP_SERVERS,
                "group.id": self.group,
                "client.id": f"consumer-{self.consumer_id}",
                "enable.auto.commit": False,
                "auto.offset.reset": "earliest",
                "partition.assignment.strategy": "range",
                # The handler is synchronous; give it room before the broker
                # considers this consumer dead, but keep failover reasonably fast.
                "session.timeout.ms": 10000,
                "heartbeat.interval.ms": 3000,
                "max.poll.interval.ms": 300000,
                "enable.partition.eof": False,
            }
        )

        self.dlt_producer = Producer(
            {
                "bootstrap.servers": BOOTSTRAP_SERVERS,
                "client.id": f"consumer-{self.consumer_id}-dlt",
                "acks": "all",
                "enable.idempotence": True,
                "message.timeout.ms": 60000,
            }
        )

        self.db = self.connect_db()

    # ------------------------------------------------------------------ db

    def connect_db(self):
        deadline = time.monotonic() + 60
        while True:
            try:
                connection = psycopg.connect(POSTGRES_DSN, connect_timeout=5)
                logging.info("connected to the sink database")
                return connection
            except psycopg.OperationalError as exc:
                if time.monotonic() >= deadline:
                    raise
                logging.warning("sink is not ready yet: %s", exc)
                time.sleep(2)

    def reconnect_db(self):
        try:
            self.db.close()
        except Exception:  # pragma: no cover - best effort cleanup
            pass
        self.db = self.connect_db()

    # ---------------------------------------------------------- rebalancing

    def on_assign(self, _consumer, partitions):
        logging.warning(
            "rebalance: assigned %s",
            [f"{p.topic}[{p.partition}]@{p.offset}" for p in partitions],
        )

    def on_revoke(self, consumer, partitions):
        logging.warning(
            "rebalance: revoking %s",
            [f"{p.topic}[{p.partition}]" for p in partitions],
        )
        # Commit everything that was already processed before losing the
        # partitions.  Only offsets that were acknowledged by the sink are
        # tracked in self.pending, so at-least-once semantics are kept.
        self.flush_commits(consumer, "rebalance")

    def on_lost(self, _consumer, partitions):
        logging.error(
            "rebalance: lost %s", [f"{p.topic}[{p.partition}]" for p in partitions]
        )

    def flush_commits(self, consumer, reason):
        offsets = [
            TopicPartition(topic, partition, offset)
            for (topic, partition), offset in self.pending.items()
        ]
        if not offsets:
            return
        try:
            consumer.commit(offsets=offsets, asynchronous=False)
            logging.info(
                "committed %d processed offset(s) during %s: %s",
                len(offsets),
                reason,
                ", ".join(f"{tp.partition}@{tp.offset}" for tp in offsets),
            )
            self.pending.clear()
            self.since_commit = 0
        except KafkaException as exc:
            logging.error("failed to commit offsets during %s: %s", reason, exc)

    # ------------------------------------------------------------ processing

    def emulate_processing(self, event):
        """Emulate real work; poison events always fail."""
        time.sleep(self.delay_s)
        if event.get("payload", {}).get("poison") is True:
            raise PoisonEvent(
                f"event {event.get('event_id')} is marked as poison"
            )

    def write_to_sink(self, msg, event):
        with self.db.transaction():
            with self.db.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO sink_events
                        (event_id, user_id, seq, event_type, consumer_id,
                         kafka_topic, kafka_partition, kafka_offset, produced_at)
                    VALUES
                        (%s::uuid, %s, %s, %s, %s, %s, %s, %s, %s::timestamptz)
                    ON CONFLICT (event_id) DO NOTHING
                    RETURNING event_id
                    """,
                    (
                        event["event_id"],
                        event["user_id"],
                        event["seq"],
                        event["type"],
                        f"consumer-{self.consumer_id}",
                        msg.topic(),
                        msg.partition(),
                        msg.offset(),
                        event.get("produced_at"),
                    ),
                )
                inserted = cur.fetchone() is not None
                if not inserted:
                    cur.execute(
                        "UPDATE dedup_stats SET duplicates = duplicates + 1 WHERE id = 1"
                    )
        return inserted

    def commit_offset(self, msg):
        # Mark the offset as safe to commit only now, after the sink write.
        self.pending[(msg.topic(), msg.partition())] = msg.offset() + 1
        self.since_commit += 1
        if self.since_commit >= self.commit_batch:
            self.flush_commits(self.consumer, "batch")

    def handle_normal(self, msg, event):
        while not self.shutdown.requested:
            try:
                self.emulate_processing(event)
                inserted = self.write_to_sink(msg, event)
                if not inserted:
                    self.duplicates += 1
                    logging.warning(
                        "duplicate delivery discarded event_id=%s user=%s seq=%s",
                        event.get("event_id"),
                        event.get("user_id"),
                        event.get("seq"),
                    )
                self.commit_offset(msg)
                self.processed += 1
                if self.processed % 100 == 0:
                    logging.info(
                        "processed=%d duplicates=%d dlt_sent=%d",
                        self.processed,
                        self.duplicates,
                        self.dlt_sent,
                    )
                return
            except psycopg.Error as exc:
                logging.error(
                    "sink write failed for event %s: %s; reconnecting and retrying",
                    event.get("event_id"),
                    exc,
                )
                self.reconnect_db()
                time.sleep(1)
        logging.warning(
            "shutdown requested before event %s was stored; offset not committed",
            event.get("event_id"),
        )

    def on_dlt_delivery(self, err, msg):
        if err is not None:
            key = msg.key().decode() if msg.key() else None
            logging.error(
                "DLT delivery failed topic=%s key=%s: %s", msg.topic(), key, err
            )

    def send_to_dlt(self, msg, event, error_reason):
        headers = [
            ("error_reason", error_reason.encode()),
            ("original_topic", msg.topic().encode()),
            ("original_partition", str(msg.partition()).encode()),
            ("original_offset", str(msg.offset()).encode()),
            ("original_event_id", str(event.get("event_id", "")).encode()),
            ("consumer_id", f"consumer-{self.consumer_id}".encode()),
        ]
        user_id = event.get("user_id")
        while not self.shutdown.requested:
            try:
                self.dlt_producer.produce(
                    DLT_TOPIC,
                    key=user_id.encode() if user_id else None,
                    value=msg.value(),
                    headers=headers,
                    on_delivery=self.on_dlt_delivery,
                )
                remaining = self.dlt_producer.flush(10)
                if remaining == 0:
                    return True
                logging.error(
                    "DLT flush left %d message(s) undelivered; retrying", remaining
                )
            except BufferError:
                self.dlt_producer.poll(0.1)
            except KafkaException as exc:
                logging.error("failed to produce to the DLT: %s", exc)
            time.sleep(1)
        return False

    def handle_poison(self, msg, event):
        error_reason = ""
        for attempt in range(1, self.max_attempts + 1):
            try:
                self.emulate_processing(event)
            except PoisonEvent as exc:
                error_reason = f"{type(exc).__name__}: {exc}"
                logging.error(
                    "poison attempt %d/%d failed for event %s user=%s seq=%s: %s",
                    attempt,
                    self.max_attempts,
                    event.get("event_id"),
                    event.get("user_id"),
                    event.get("seq"),
                    exc,
                )
        if not self.send_to_dlt(msg, event, error_reason):
            logging.warning(
                "shutdown while moving event %s to the DLT; offset not committed",
                event.get("event_id"),
            )
            return
        self.commit_offset(msg)
        self.dlt_sent += 1
        logging.warning(
            "event %s moved to %s after %d failed attempts",
            event.get("event_id"),
            DLT_TOPIC,
            self.max_attempts,
        )

    def handle_malformed(self, msg, error):
        logging.error(
            "malformed message at %s[%d]@%d: %s",
            msg.topic(),
            msg.partition(),
            msg.offset(),
            error,
        )
        if not self.send_to_dlt(msg, {}, f"MalformedEvent: {error}"):
            return
        self.commit_offset(msg)
        self.dlt_sent += 1

    def handle(self, msg):
        try:
            event = json.loads(msg.value())
        except (TypeError, ValueError) as exc:
            self.handle_malformed(msg, exc)
            return
        if event.get("payload", {}).get("poison") is True:
            self.handle_poison(msg, event)
        else:
            self.handle_normal(msg, event)

    # -------------------------------------------------------------- run loop

    def run(self):
        self.shutdown.install()
        logging.info(
            "consumer %d started: group=%s processing_delay=%dms auto.offset.reset=earliest",
            self.consumer_id,
            self.group,
            int(self.delay_s * 1000),
        )
        self.consumer.subscribe(
            [EVENTS_TOPIC],
            on_assign=self.on_assign,
            on_revoke=self.on_revoke,
            on_lost=self.on_lost,
        )
        logging.info("subscribed to %s", EVENTS_TOPIC)
        try:
            while not self.shutdown.requested:
                msg = self.consumer.poll(0.5)
                if msg is None:
                    # No new messages: flush the last partial batch so the
                    # consumer-group lag can reach zero while the service
                    # stays healthy.  The offsets are still only committed
                    # after their sink writes succeeded.
                    if self.pending:
                        self.flush_commits(self.consumer, "idle")
                    continue
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    logging.error("consumer error: %s", msg.error())
                    continue
                self.handle(msg)
        finally:
            self.flush_commits(self.consumer, "shutdown")
            self.consumer.close()
            self.dlt_producer.flush(10)
            self.db.close()
            logging.info(
                "stopped: processed=%d duplicates=%d dlt_sent=%d",
                self.processed,
                self.duplicates,
                self.dlt_sent,
            )


def main():
    setup_logging("consumer")
    ConsumerApp().run()


if __name__ == "__main__":
    main()
