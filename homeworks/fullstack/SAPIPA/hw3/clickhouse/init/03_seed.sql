-- This runs only until 04_complete.sh records a successful first load.
-- Clear any partial load if the container stopped during initialization.
TRUNCATE TABLE default.events;

INSERT INTO default.events
WITH
    toDateTime('2026-09-01 00:00:00', 'UTC') AS seed_start,
    toDateTime('2026-12-01 00:00:00', 'UTC') AS seed_end,
    toUInt64(dateDiff('second', seed_start, seed_end)) AS span_seconds,
    rand() % 100 AS event_roll,
    multiIf(event_roll < 50, 'view',
            event_roll < 75, 'click',
            event_roll < 88, 'add_to_cart',
            event_roll < 98, 'purchase',
            'refund') AS kind,
    (cityHash64(number, 3) % 10000) / 10000.0 AS amount_roll,
    toUInt64(floor(100 + 99900 * pow(amount_roll, 3))) AS positive_cents
SELECT
    addSeconds(seed_start, cityHash64(number, 1) % span_seconds),
    kind,
    cityHash64(number, 2) % 100000 + 1,
    ['DE', 'FR', 'GB', 'IN', 'JP', 'US'][cityHash64(number, 4) % 6 + 1],
    toDecimal64(if(kind IN ('view', 'click'), 0, positive_cents), 2) / 100
FROM numbers(10000000)
SETTINGS max_threads = 2, max_insert_threads = 1;
