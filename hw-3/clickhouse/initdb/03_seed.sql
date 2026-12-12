INSERT INTO events
WITH
    rand() % 100 AS type_roll,
    multiIf(
        type_roll < 50, 'view',
        type_roll < 75, 'click',
        type_roll < 87, 'add_to_cart',
        type_roll < 95, 'purchase',
        'refund'
    ) AS generated_type
SELECT
    toDateTime('2026-09-01 00:00:00') + toIntervalSecond(number % 7862400) AS event_time,
    generated_type AS event_type,
    number % 100000 + 1 AS user_id,
    arrayElement(['RU', 'US', 'DE', 'FR', 'IN', 'BR'], number % 6 + 1) AS country,
    if(
        generated_type IN ('view', 'click'),
        toDecimal64(0, 2),
        toDecimal64(round(pow((rand() + 1) / 4294967296.0, 4) * 10000, 2), 2)
    ) AS amount
FROM numbers(10000000);
