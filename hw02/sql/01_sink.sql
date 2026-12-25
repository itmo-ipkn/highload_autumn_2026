CREATE TABLE IF NOT EXISTS processed (
    write_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    user_id bigint NOT NULL,
    seq bigint NOT NULL CHECK (seq >= 1),
    event_id uuid NOT NULL,
    pod_id text NOT NULL,
    topic text NOT NULL,
    partition_id integer NOT NULL,
    kafka_offset bigint NOT NULL,
    written_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
