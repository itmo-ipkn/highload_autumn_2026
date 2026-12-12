-- Fact table with raw events.
--  * PARTITION BY month: data spans 3 months -> 3 partitions; old months can be dropped
--    with ALTER TABLE ... DROP PARTITION, and queries with a time filter skip whole months.
--  * ORDER BY (event_type, event_time, user_id): event_type has only 5 values, so it goes first
--    (long runs of equal values compress well and WHERE event_type = 'purchase' reads ~5% of
--    granules); inside a type rows are sorted by time, which serves "per type per hour" reports
--    and time-range filters; user_id last as a tie-breaker.
CREATE TABLE IF NOT EXISTS default.events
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
