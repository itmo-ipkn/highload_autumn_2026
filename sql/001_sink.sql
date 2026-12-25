CREATE TABLE processed_events (
    write_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id uuid NOT NULL UNIQUE,
    user_id text NOT NULL,
    seq bigint NOT NULL CHECK (seq > 0),
    consumer_id integer NOT NULL,
    topic text NOT NULL,
    partition_id integer NOT NULL CHECK (partition_id >= 0),
    kafka_offset bigint NOT NULL CHECK (kafka_offset >= 0)
);

CREATE TABLE sink_stats (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    duplicates bigint NOT NULL DEFAULT 0
);

INSERT INTO sink_stats DEFAULT VALUES;
