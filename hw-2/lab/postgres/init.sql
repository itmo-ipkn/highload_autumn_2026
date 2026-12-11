-- Sink for processed events.  event_id is the idempotency key, so a
-- re-delivered message cannot create a second row.
CREATE TABLE IF NOT EXISTS sink_events (
    event_id        uuid PRIMARY KEY,
    user_id         text        NOT NULL,
    seq             bigint      NOT NULL,
    event_type      text        NOT NULL,
    consumer_id     text        NOT NULL,
    kafka_topic     text        NOT NULL,
    kafka_partition integer     NOT NULL,
    kafka_offset    bigint      NOT NULL,
    produced_at     timestamptz,
    processed_at    timestamptz NOT NULL DEFAULT clock_timestamp(),
    insert_order    bigserial   NOT NULL
);

CREATE INDEX IF NOT EXISTS sink_events_user_order_idx
    ON sink_events (user_id, insert_order);

-- Counter of duplicate deliveries that were discarded by the idempotent
-- insert.  A separate row keeps the counter across restarts.
CREATE TABLE IF NOT EXISTS dedup_stats (
    id         smallint PRIMARY KEY,
    duplicates bigint   NOT NULL DEFAULT 0
);

INSERT INTO dedup_stats (id, duplicates)
VALUES (1, 0)
ON CONFLICT (id) DO NOTHING;
