INSERT INTO events
WITH
    toDateTime('2026-09-01 00:00:00') AS start_time,
    rand() % 100 AS type_bucket,
    rand64() % 100 AS country_bucket
SELECT
    start_time + toIntervalSecond(rand() % 7776000) AS event_time,
    multiIf(
        type_bucket < 50, 'view',
        type_bucket < 75, 'click',
        type_bucket < 90, 'add_to_cart',
        type_bucket < 98, 'purchase',
        'refund'
    ) AS event_type,
    rand() % 100000 + 1 AS user_id,
    multiIf(
        country_bucket < 50, 'RU',
        country_bucket < 65, 'US',
        country_bucket < 75, 'DE',
        country_bucket < 85, 'GB',
        'IN'
    ) AS country,
    if(
        event_type IN ('view', 'click'),
        toDecimal64(0, 2),
        toDecimal64(round(exp(rand() / 4294967295 * 5) * (1 + user_id % 100), 2), 2)
    ) AS amount
FROM numbers(10000000);
