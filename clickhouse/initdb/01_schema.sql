-- 01_schema.sql : event store on MergeTree
CREATE DATABASE IF NOT EXISTS analytics;

CREATE TABLE IF NOT EXISTS analytics.events
(
    event_time  DateTime,
    event_type  LowCardinality(String),
    user_id     UInt64,
    country     LowCardinality(String),
    amount      Decimal(12, 2)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(event_time)
ORDER BY (event_type, toStartOfHour(event_time), user_id)
SETTINGS index_granularity = 8192;
