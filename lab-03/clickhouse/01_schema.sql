CREATE DATABASE IF NOT EXISTS lab03;

CREATE TABLE IF NOT EXISTS lab03.events
(
    event_time DateTime,
    event_type LowCardinality(String),
    user_id    UInt64,
    country    LowCardinality(String),
    amount     Decimal(12, 2)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(event_time)
ORDER BY (event_type, event_time, user_id);
