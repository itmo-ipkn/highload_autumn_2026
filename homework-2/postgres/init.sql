CREATE TABLE events (
    id            BIGSERIAL,
    event_id      UUID PRIMARY KEY,
    user_id       TEXT NOT NULL,
    seq           BIGINT NOT NULL,
    pod_id        TEXT NOT NULL,
    topic         TEXT NOT NULL,
    partition     INT NOT NULL,
    record_offset BIGINT NOT NULL,
    processed_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE duplicates (
    pod_id TEXT PRIMARY KEY,
    count  BIGINT NOT NULL
);
