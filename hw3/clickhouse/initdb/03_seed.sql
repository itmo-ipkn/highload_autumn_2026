INSERT INTO analytics.events (event_time, event_type, user_id, country, amount)
SELECT
    now() - toIntervalSecond(rand() % 7776000) AS event_time,
    multiIf(
        rand() % 100 < 57, 'view',
        rand() % 100 < 81, 'click',
        rand() % 100 < 92, 'add_to_cart',
        rand() % 100 < 98, 'purchase',
        'refund'
    ) AS event_type,
    (rand() % 100000) + 1 AS user_id,
    arrayElement(['US', 'DE', 'RU', 'AT', 'JP', 'FR'], (rand() % 6) + 1) AS country,
    if(
        event_type IN ('view', 'click'),
        toDecimal64(0, 2),
        toDecimal64(least(exp(randNormal(3.8, 0.7225)), 50000.0), 2)
    ) AS amount
FROM numbers(10000000);
