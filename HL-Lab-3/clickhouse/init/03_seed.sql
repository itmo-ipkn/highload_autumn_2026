INSERT INTO lab.events
SELECT
    toDateTime('2026-09-01 00:00:00', 'UTC') + toIntervalSecond(number % (91 * 86400)),
    multiIf(
        event_roll < 55, 'view',
        event_roll < 80, 'click',
        event_roll < 92, 'add_to_cart',
        event_roll < 98, 'purchase',
        'refund'
    ) AS event_type,
    toUInt64(number % 100000 + 1),
    ['RU', 'US', 'DE', 'IN', 'BR'][rand(2) % 5 + 1],
    if(
        event_type IN ('view', 'click'),
        toDecimal64(0, 2),
        toDecimal64(toString(round(least(randLogNormal(4, 1.2), 1000000), 2)), 2)
    )
FROM
(
    SELECT number, rand(1) % 100 AS event_roll
    FROM numbers(10000000)
)
WHERE (SELECT count() FROM lab.events) = 0
SETTINGS max_threads = 2;
