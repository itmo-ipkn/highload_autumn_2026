import json
import os
import sqlite3
from pathlib import Path


SCHEMA = """
CREATE TABLE IF NOT EXISTS generated (
    event_id TEXT PRIMARY KEY,
    producer_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    body TEXT NOT NULL,
    acknowledged INTEGER NOT NULL DEFAULT 0,
    UNIQUE(user_id, seq)
);
CREATE TABLE IF NOT EXISTS processed (
    write_id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL UNIQUE,
    user_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    consumer_id TEXT NOT NULL,
    topic TEXT NOT NULL,
    partition_id INTEGER NOT NULL,
    kafka_offset INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS counters (
    name TEXT PRIMARY KEY,
    value INTEGER NOT NULL
);
INSERT OR IGNORE INTO counters VALUES ('duplicates', 0);
"""


def connect(path=None):
    path = path or os.getenv("SINK_PATH", "/data/sink.db")
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(path, timeout=30)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA synchronous=FULL")
    return db


def initialize(db):
    db.executescript(SCHEMA)


def save(db, event, consumer_id, topic, partition, offset):
    # SQLite serializes writers; write_id therefore orders committed inserts.
    # A conflict and its duplicate counter increment belong to one transaction.
    with db:
        inserted = db.execute(
            "INSERT INTO processed "
            "(event_id, user_id, seq, consumer_id, topic, partition_id, kafka_offset) "
            "VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT(event_id) DO NOTHING",
            (event["event_id"], event["user_id"], event["seq"], consumer_id,
             topic, partition, offset),
        ).rowcount
        if not inserted:
            db.execute("UPDATE counters SET value=value+1 WHERE name='duplicates'")
    return bool(inserted)


def remember(db, producer_id, event):
    with db:
        db.execute(
            "INSERT INTO generated (event_id, producer_id, user_id, seq, body) "
            "VALUES (?, ?, ?, ?, ?)",
            (event["event_id"], producer_id, event["user_id"], event["seq"], json.dumps(event)),
        )


if __name__ == "__main__":
    with connect() as db:
        initialize(db)
