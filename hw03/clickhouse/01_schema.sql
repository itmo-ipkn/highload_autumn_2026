CREATE TABLE IF NOT EXISTS default.events
(
    event_time DateTime('UTC'),
    event_type LowCardinality(String),
    user_id UInt64,
    country LowCardinality(String),
    amount Decimal(12,2)
)
ENGINE = MergeTree
PARTITION BY {{PARTITION_BY}}
ORDER BY {{ORDER_BY}};
