-- A producer has at most one event awaiting an acknowledgement at a time.
CREATE TABLE IF NOT EXISTS produced (
    pod_id integer NOT NULL,
    ordinal bigint NOT NULL CHECK (ordinal > 0),
    user_id bigint NOT NULL,
    seq bigint NOT NULL CHECK (seq > 0),
    event_id uuid UNIQUE NOT NULL,
    key_mode text NOT NULL CHECK (key_mode IN ('user_id', 'none')),
    pending text,
    PRIMARY KEY (pod_id, ordinal),
    UNIQUE (user_id, seq)
);

CREATE UNIQUE INDEX IF NOT EXISTS processed_by_event ON processed (event_id);
CREATE INDEX IF NOT EXISTS processed_by_user_write ON processed (user_id, write_id);
CREATE TABLE IF NOT EXISTS duplicate_attempts (
    event_id uuid PRIMARY KEY REFERENCES processed (event_id),
    attempts bigint NOT NULL CHECK (attempts > 0)
);
