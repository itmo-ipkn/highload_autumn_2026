CREATE TABLE IF NOT EXISTS results (
    event_id TEXT PRIMARY KEY, user_id INTEGER NOT NULL, seq INTEGER NOT NULL,
    pod TEXT NOT NULL, topic TEXT NOT NULL, partition INTEGER NOT NULL, offset INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS counters (name TEXT PRIMARY KEY, value INTEGER NOT NULL);

INSERT OR IGNORE INTO counters VALUES ('discarded_duplicates', 0);

CREATE TABLE IF NOT EXISTS failures (
    topic TEXT, partition INTEGER, offset INTEGER, attempts INTEGER NOT NULL, reason TEXT NOT NULL,
    PRIMARY KEY(topic, partition, offset)
);
