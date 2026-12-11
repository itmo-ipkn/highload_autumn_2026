SET max_threads = 2;
SET max_insert_threads = 1;

DROP TABLE IF EXISTS default.events_seed SYNC;
CREATE TABLE default.events_seed AS default.events;

INSERT INTO default.events_seed
WITH
    toDateTime('2026-09-01 00:00:00', 'UTC') AS start_at,
    toDateTime('2026-12-01 00:00:00', 'UTC') AS end_at,
    rand() % 100 AS event_bucket,
    multiIf(
        event_bucket < 50, 'view',
        event_bucket < 75, 'click',
        event_bucket < 87, 'add_to_cart',
        event_bucket < 97, 'purchase',
        'refund'
    ) AS event_kind,
    ['BR', 'DE', 'FR', 'GB', 'IN', 'JP', 'RU', 'US'] AS countries,
    rand(3) / 4294967296.0 AS u,
    if(event_kind IN ('view', 'click'), 0, 100 + toUInt32(99900 * u * u * u)) AS amount_cents
SELECT
    start_at + toIntervalSecond(rand(1) % dateDiff('second', start_at, end_at)),
    event_kind,
    1 + number % 100000,
    countries[1 + rand(2) % length(countries)],
    CAST(toDecimal64(amount_cents, 2) / 100 AS Decimal(12, 2))
FROM numbers(10000000);

SELECT throwIf(count() != 10000000, 'Unexpected number of seed rows') FROM default.events_seed;
EXCHANGE TABLES default.events AND default.events_seed;
DROP TABLE default.events_seed SYNC;
