INSERT INTO lab03.events
    (event_time, event_type, user_id, country, amount)
SELECT
    toDateTime('2026-09-01 00:00:00') + (rand(1) % (90 * 86400)) AS event_time,
    multiIf(
        rand(2) % 1000 < 450, 'view',
        rand(2) % 1000 < 750, 'click',
        rand(2) % 1000 < 870, 'add_to_cart',
        rand(2) % 1000 < 950, 'purchase',
        'refund'
    ) AS event_type,
    1 + (rand(3) % 100000) AS user_id,
    multiIf(
        rand(4) % 1000 < 250, 'RU',
        rand(4) % 1000 < 450, 'US',
        rand(4) % 1000 < 600, 'DE',
        rand(4) % 1000 < 700, 'KZ',
        rand(4) % 1000 < 800, 'BY',
        rand(4) % 1000 < 900, 'CN',
        rand(4) % 1000 < 950, 'TR',
        'PL'
    ) AS country,
    if(
        event_type IN ('view', 'click'),
        CAST(0, 'Decimal(12, 2)'),
        CAST(least(100000.0, randLogNormal(3.2, 0.9)), 'Decimal(12, 2)')
    ) AS amount
FROM numbers(10000000)
WHERE (SELECT count() FROM lab03.events) = 0;
