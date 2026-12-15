import json
import logging
import os
import signal
import threading
import time

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer

from app.config import KAFKA_BOOTSTRAP_SERVERS
from app.storage import Storage

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger("consumer")


class PoisonEventError(Exception):
    pass


class EventConsumer:
    def __init__(self):
        self.consumer_id = os.getenv("CONSUMER_ID", "consumer-unknown")
        self.processing_delay = float(os.getenv("PROCESSING_DELAY_MS", "50")) / 1000
        self.retry_delay = float(os.getenv("RETRY_DELAY_MS", "200")) / 1000
        self.stopping = threading.Event()
        self.storage = Storage()
        self.dlt_producer = Producer(
            {
                "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
                "acks": "all",
                "enable.idempotence": True,
                "client.id": f"{self.consumer_id}-dlt",
            }
        )
        self.consumer = Consumer(
            {
                "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
                "group.id": "events-processor",
                "client.id": self.consumer_id,
                "enable.auto.commit": False,
                "auto.offset.reset": "earliest",
                "partition.assignment.strategy": "cooperative-sticky",
            }
        )

    def commit(self, message):
        try:
            self.consumer.commit(message=message, asynchronous=False)
        except KafkaException as error:
            logger.error(
                "Offset commit failed event_id=%s error=%s",
                json.loads(message.value())["event_id"],
                error,
            )

    def send_to_dlt(self, event, message, reason):
        delivered = threading.Event()
        errors = []

        def delivery_report(error, delivered_message):
            if error is not None:
                errors.append(error)
                logger.error("DLT delivery failed event_id=%s error=%s", event["event_id"], error)
            else:
                logger.info(
                    "Sent to DLT event_id=%s topic=%s partition=%s offset=%s",
                    event["event_id"],
                    delivered_message.topic(),
                    delivered_message.partition(),
                    delivered_message.offset(),
                )
            delivered.set()

        headers = [
            ("error_reason", reason.encode()),
            ("source_topic", message.topic().encode()),
            ("source_partition", str(message.partition()).encode()),
            ("source_offset", str(message.offset()).encode()),
        ]
        while True:
            try:
                self.dlt_producer.produce(
                    "events.dlt",
                    key=event["user_id"].encode(),
                    value=message.value(),
                    headers=headers,
                    on_delivery=delivery_report,
                )
                break
            except BufferError:
                self.dlt_producer.poll(0.5)

        remaining = self.dlt_producer.flush(30)
        if remaining or not delivered.is_set() or errors:
            raise RuntimeError(f"DLT delivery was not confirmed for {event['event_id']}")

    def handle_failure(self, event, message, error):
        attempts = self.storage.record_failure(event["event_id"])
        logger.warning(
            "Processing failed event_id=%s attempt=%s error=%s",
            event["event_id"],
            attempts,
            error,
        )
        if attempts < 3:
            return False

        self.send_to_dlt(event, message, str(error))
        self.storage.mark_dlt(event, message)
        self.commit(message)
        return True

    def process(self, message):
        event = json.loads(message.value())
        while True:
            try:
                if self.storage.is_in_dlt(event["event_id"]):
                    self.commit(message)
                    return
                if event["payload"].get("poison"):
                    raise PoisonEventError("Poison event")

                time.sleep(self.processing_delay)
                inserted = self.storage.save_event(event, self.consumer_id, message)
                if not inserted:
                    logger.info("Duplicate discarded event_id=%s", event["event_id"])
                self.commit(message)
                return
            except Exception as error:
                try:
                    if self.handle_failure(event, message, error):
                        return
                except Exception as retry_error:
                    logger.error(
                        "Failure handling failed event_id=%s error=%s",
                        event["event_id"],
                        retry_error,
                    )
                self.stopping.wait(self.retry_delay)

    def on_assign(self, _, partitions):
        logger.info("Assigned partitions=%s", partitions)

    def on_revoke(self, consumer, partitions):
        logger.info("Revoking partitions=%s", partitions)
        try:
            consumer.commit(asynchronous=False)
        except KafkaException as error:
            if error.args[0].code() == KafkaError._NO_OFFSET:
                logger.info("No offsets to commit during rebalance")
            else:
                logger.error("Rebalance offset commit failed error=%s", error)

    def on_lost(self, _, partitions):
        logger.warning("Lost partitions=%s", partitions)

    def run(self):
        def stop(*_):
            self.stopping.set()

        signal.signal(signal.SIGTERM, stop)
        signal.signal(signal.SIGINT, stop)
        self.consumer.subscribe(
            ["events"],
            on_assign=self.on_assign,
            on_revoke=self.on_revoke,
            on_lost=self.on_lost,
        )
        logger.info("Started consumer=%s", self.consumer_id)
        try:
            while not self.stopping.is_set():
                message = self.consumer.poll(0.5)
                if message is None:
                    continue
                if message.error():
                    logger.error("Kafka consume error=%s", message.error())
                    continue
                self.process(message)
        finally:
            self.consumer.close()
            remaining = self.dlt_producer.flush(30)
            if remaining:
                logger.error("Stopped with %s undelivered DLT messages", remaining)
            self.storage.close()


if __name__ == "__main__":
    EventConsumer().run()
