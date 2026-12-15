import psycopg

from app.config import DATABASE_DSN


class Storage:
    def __init__(self):
        self.connection = psycopg.connect(DATABASE_DSN, autocommit=True)

    def save_event(self, event, consumer_id, message):
        with self.connection.transaction():
            with self.connection.cursor() as cursor:
                cursor.execute(
                    """
                    INSERT INTO processed_events (
                        event_id, user_id, seq, consumer_id,
                        source_topic, source_partition, source_offset
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (event_id) DO NOTHING
                    RETURNING event_id
                    """,
                    (
                        event["event_id"],
                        event["user_id"],
                        event["seq"],
                        consumer_id,
                        message.topic(),
                        message.partition(),
                        message.offset(),
                    ),
                )
                inserted = cursor.fetchone() is not None
                if not inserted:
                    cursor.execute(
                        """
                        UPDATE processing_stats
                        SET duplicate_count = duplicate_count + 1
                        WHERE id = 1
                        """
                    )
        return inserted

    def record_failure(self, event_id):
        with self.connection.cursor() as cursor:
            cursor.execute(
                """
                INSERT INTO event_attempts (event_id, attempts)
                VALUES (%s, 1)
                ON CONFLICT (event_id)
                DO UPDATE SET attempts = event_attempts.attempts + 1
                RETURNING attempts
                """,
                (event_id,),
            )
            return cursor.fetchone()[0]

    def is_in_dlt(self, event_id):
        with self.connection.cursor() as cursor:
            cursor.execute(
                "SELECT 1 FROM dlt_records WHERE event_id = %s", (event_id,)
            )
            return cursor.fetchone() is not None

    def mark_dlt(self, event, message):
        with self.connection.cursor() as cursor:
            cursor.execute(
                """
                INSERT INTO dlt_records (
                    event_id, source_topic, source_partition, source_offset
                ) VALUES (%s, %s, %s, %s)
                ON CONFLICT (event_id) DO NOTHING
                """,
                (
                    event["event_id"],
                    message.topic(),
                    message.partition(),
                    message.offset(),
                ),
            )

    def close(self):
        self.connection.close()
