import os

import psycopg


def connect():
    return psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "events"),
        user=os.getenv("POSTGRES_USER", "processor"),
        password=os.environ["POSTGRES_PASSWORD"],
        autocommit=True,
    )


def save_event(conn, event, *, consumer_id, topic, partition, offset):
    with conn.transaction(), conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
                    (event["user_id"],))
        cur.execute(
            """
            INSERT INTO processed_events
                (event_id, user_id, seq, consumer_id, topic, partition_id, kafka_offset)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (event_id) DO NOTHING
            """,
            (event["event_id"], event["user_id"], event["seq"],
             consumer_id, topic, partition, offset),
        )
        inserted = cur.rowcount == 1
        if not inserted:
            cur.execute("UPDATE sink_stats SET duplicates = duplicates + 1")
    return inserted
