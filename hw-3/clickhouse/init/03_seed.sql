INSERT INTO default.events (event_time, event_type, user_id, country, amount)
SELECT
    event_time,
    event_type,
    user_id,
    country,
    if(event_type IN ('view', 'click'),
       toDecimal64(0, 2),
       toDecimal64(round(10000 * pow(rand() / 4294967295.0, 4), 2), 2)) AS amount
FROM
(
    SELECT
        toDateTime('2026-09-01 00:00:00', 'UTC') + (rand() % 7862400) AS event_time,
        multiIf(event_bucket < 55, 'view',
                event_bucket < 80, 'click',
                event_bucket < 90, 'add_to_cart',
                event_bucket < 98, 'purchase',
                'refund') AS event_type,
        1 + (rand() % 100000) AS user_id,
        ['RU', 'US', 'DE', 'IN', 'BR'][1 + (rand() % 5)] AS country
    FROM
    (
        SELECT rand() % 100 AS event_bucket
        FROM numbers(10000000)
    )
);
