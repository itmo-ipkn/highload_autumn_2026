CREATE TABLE IF NOT EXISTS processed_events (
    event_id     TEXT        PRIMARY KEY,
    user_id      TEXT        NOT NULL,
    seq          BIGINT      NOT NULL,
    consumer_id  TEXT        NOT NULL,
    topic        TEXT        NOT NULL,
    partition    INTEGER     NOT NULL,
    "offset"     BIGINT      NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX IF NOT EXISTS idx_processed_events_user_seq
    ON processed_events (user_id, seq);

CREATE TABLE IF NOT EXISTS counters (
    name  TEXT   PRIMARY KEY,
    value BIGINT NOT NULL DEFAULT 0
);

INSERT INTO counters (name, value) VALUES ('duplicate_drops', 0)
    ON CONFLICT (name) DO NOTHING;

-- Producers own disjoint user_id ranges; this keeps seq continuous across pod restarts.
CREATE TABLE IF NOT EXISTS producer_state (
    user_id  TEXT   PRIMARY KEY,
    last_seq BIGINT NOT NULL
);
