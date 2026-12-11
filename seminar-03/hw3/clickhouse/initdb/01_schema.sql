-- 01_schema.sql — database + partition key / sort key.

CREATE DATABASE IF NOT EXISTS hw3;

CREATE TABLE IF NOT EXISTS hw3.events
(
    event_id   UInt64,
    user_id    UInt64,
    event_type LowCardinality(String),
    country    LowCardinality(String),
    event_time DateTime,
    amount     Decimal(12, 2)
)
ENGINE = MergeTree
-- Partition key: one partition per calendar month. The seeded range is exactly
-- three months, so `system.parts` shows three partitions, and every query in
-- the task filters on a month/hour, which prunes partitions.
PARTITION BY toYYYYMM(event_time)
-- Sort key: (event_type, event_time). All three required queries group or
-- filter by event_type first and then read a time range, so this key makes the
-- granules contiguous and the primary index usable for both query 1 and 2.
ORDER BY (event_type, event_time);
