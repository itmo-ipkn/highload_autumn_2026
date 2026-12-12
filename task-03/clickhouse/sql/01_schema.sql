CREATE DATABASE IF NOT EXISTS analytics;

CREATE TABLE analytics.events
(
    event_time   DateTime,
    event_type   LowCardinality(String),
    user_id      UInt64,
    country      LowCardinality(String),
    amount       Decimal(12, 2)
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(event_time)
ORDER BY (event_time, user_id)
SETTINGS index_granularity = 8192;
