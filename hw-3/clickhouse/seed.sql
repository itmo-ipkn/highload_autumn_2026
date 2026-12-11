-- A failed insert leaves only the staging table incomplete. A rerun rebuilds it;
-- readers see the previous complete dataset until the atomic exchange.
CREATE TABLE IF NOT EXISTS hw3.events_seed AS hw3.events;
TRUNCATE TABLE hw3.events_seed;

INSERT INTO hw3.events_seed
SELECT
    toDateTime('2026-09-01 00:00:00', 'UTC') + toIntervalSecond(rand(2) % 7862400),
    multiIf(roll < 60, 'view', roll < 85, 'click', roll < 93, 'add_to_cart',
        roll < 99, 'purchase', 'refund') AS event_type,
    toUInt64(1 + rand(3) % 100000),
    ['RU', 'US', 'DE', 'IN', 'BR'][1 + rand(5) % 5],
    CAST(if(event_type IN ('view', 'click'), 0,
        round(pow((rand(4) % 10000) / 10000., 4) * 1000000) / 100), 'Decimal(12, 2)')
FROM (SELECT number, rand(1) % 100 AS roll FROM numbers(10000000))
SETTINGS max_threads = 2, max_memory_usage = 2000000000;

EXCHANGE TABLES hw3.events AND hw3.events_seed;
DROP TABLE hw3.events_seed;
