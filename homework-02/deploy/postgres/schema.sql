CREATE TABLE IF NOT EXISTS events_sink (
    ingest_id      bigint GENERATED ALWAYS AS IDENTITY,
    event_id       uuid        PRIMARY KEY,
    run_id         text        NOT NULL,
    user_id        text        NOT NULL,
    seq            bigint      NOT NULL CHECK (seq >= 1),
    type           text        NOT NULL,
    produced_at    timestamptz NOT NULL,
    payload        jsonb       NOT NULL,
    consumer_pod   text        NOT NULL,
    topic          text        NOT NULL,
    kafka_partition integer    NOT NULL,
    kafka_offset   bigint      NOT NULL,
    user_ord       bigint      NOT NULL,
    max_seq_before bigint      NOT NULL,
    out_of_order   boolean     GENERATED ALWAYS AS (seq < max_seq_before) STORED,
    inserted_at    timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (user_id, user_ord)
);

CREATE INDEX IF NOT EXISTS events_sink_run_user_seq ON events_sink (run_id, user_id, seq);

CREATE TABLE IF NOT EXISTS user_progress (
    user_id  text   PRIMARY KEY,
    run_id   text   NOT NULL,
    last_ord bigint NOT NULL,
    max_seq  bigint NOT NULL
);

CREATE TABLE IF NOT EXISTS duplicate_attempts (
    id              bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id        uuid        NOT NULL REFERENCES events_sink (event_id),
    run_id          text        NOT NULL,
    user_id         text        NOT NULL,
    seq             bigint      NOT NULL,
    same_content    boolean     NOT NULL,
    consumer_pod    text        NOT NULL,
    topic           text        NOT NULL,
    kafka_partition integer     NOT NULL,
    kafka_offset    bigint      NOT NULL,
    attempted_at    timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX IF NOT EXISTS duplicate_attempts_run ON duplicate_attempts (run_id);
