import os

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS", "kafka-1:9092,kafka-2:9092,kafka-3:9092"
)
DATABASE_DSN = os.getenv(
    "DATABASE_DSN", "postgresql://events:events@postgres:5432/events"
)
