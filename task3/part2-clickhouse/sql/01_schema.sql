-- 01_schema.sql: таблица events на MergeTree
CREATE DATABASE IF NOT EXISTS hw;

CREATE TABLE IF NOT EXISTS hw.events
(
    event_time  DateTime,
    event_type  LowCardinality(String),
    user_id     UInt64,
    country     LowCardinality(String),
    amount      Decimal(12, 2)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(event_time)
ORDER BY (event_type, event_time, user_id)
SETTINGS index_granularity = 8192;
