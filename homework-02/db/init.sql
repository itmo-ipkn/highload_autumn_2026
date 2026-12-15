CREATE TABLE processed_events (
    event_id UUID PRIMARY KEY,
    user_id TEXT NOT NULL,
    seq BIGINT NOT NULL CHECK (seq >= 1),
    consumer_id TEXT NOT NULL,
    source_topic TEXT NOT NULL,
    source_partition INTEGER NOT NULL,
    source_offset BIGINT NOT NULL,
    write_order BIGINT GENERATED ALWAYS AS IDENTITY,
    written_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX processed_events_user_order
    ON processed_events (user_id, write_order);

CREATE TABLE processing_stats (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    duplicate_count BIGINT NOT NULL DEFAULT 0
);

INSERT INTO processing_stats (id) VALUES (1);

CREATE TABLE event_attempts (
    event_id UUID PRIMARY KEY,
    attempts INTEGER NOT NULL CHECK (attempts >= 1)
);

CREATE TABLE dlt_records (
    event_id UUID PRIMARY KEY,
    source_topic TEXT NOT NULL,
    source_partition INTEGER NOT NULL,
    source_offset BIGINT NOT NULL,
    sent_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
