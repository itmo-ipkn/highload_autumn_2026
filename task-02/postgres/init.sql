CREATE TABLE IF NOT EXISTS sink (
    event_id     UUID PRIMARY KEY,
    user_id      TEXT NOT NULL,
    seq          INT NOT NULL,
    consumer_id  TEXT NOT NULL,
    topic        TEXT NOT NULL,
    partition    INT NOT NULL,
    "offset"       BIGINT NOT NULL,
    written_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_sink_user_id_seq ON sink (user_id, seq);
CREATE INDEX IF NOT EXISTS idx_sink_user_written_at ON sink (user_id, written_at);

CREATE TABLE IF NOT EXISTS dlt (
    event_id   UUID PRIMARY KEY,
    user_id    TEXT NOT NULL,
    seq        INT,
    raw        JSONB NOT NULL,
    error      TEXT,
    failed_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_dlt_user_id_seq ON dlt (user_id, seq);

CREATE TABLE IF NOT EXISTS dedup_stats (
    id    TEXT PRIMARY KEY,
    count BIGINT NOT NULL DEFAULT 0
);

INSERT INTO dedup_stats (id, count) VALUES ('global', 0)
ON CONFLICT (id) DO NOTHING;
