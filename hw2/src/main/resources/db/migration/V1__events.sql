CREATE TABLE producer_runs (
    producer_id integer PRIMARY KEY,
    users_count integer NOT NULL CHECK (users_count > 0),
    target_events bigint NOT NULL CHECK (target_events >= 0),
    key_mode text NOT NULL CHECK (key_mode IN ('user_id', 'none')),
    finished boolean NOT NULL DEFAULT false
);

CREATE TABLE produced_events (
    event_id uuid PRIMARY KEY,
    producer_id integer NOT NULL REFERENCES producer_runs(producer_id),
    event_index bigint NOT NULL CHECK (event_index > 0),
    user_id text NOT NULL,
    seq bigint NOT NULL CHECK (seq > 0),
    event_json text NOT NULL,
    published_at timestamptz,
    kafka_partition integer,
    kafka_offset bigint,
    UNIQUE (producer_id, event_index),
    UNIQUE (user_id, seq)
);

CREATE TABLE processed_events (
    event_id uuid PRIMARY KEY,
    user_id text NOT NULL,
    seq bigint NOT NULL CHECK (seq > 0),
    consumer_id integer NOT NULL,
    topic text NOT NULL,
    kafka_partition integer NOT NULL,
    kafka_offset bigint NOT NULL,
    processing_order bigserial NOT NULL UNIQUE,
    processed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    event_json text NOT NULL
);

CREATE INDEX processed_events_user_order ON processed_events (user_id, processing_order);

CREATE TABLE consumer_metrics (
    consumer_id integer PRIMARY KEY,
    duplicates bigint NOT NULL DEFAULT 0
);
