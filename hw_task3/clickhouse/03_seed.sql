INSERT INTO events
    (event_time, event_type, user_id, country, amount)
SELECT
    event_time,
    event_type,
    user_id,
    country,
    toDecimal64(
        if(
            event_type IN ('view', 'click'),
            0.0,
            round(1 + 999 * pow(amount_random, 3), 2)
        ),
        2
    )
FROM
(
    SELECT
        toDateTime('2026-09-01 00:00:00')
            + toIntervalSecond(rand(1) % (91 * 86400))
            AS event_time,

        multiIf(
            event_random < 50, 'view',
            event_random < 75, 'click',
            event_random < 90, 'add_to_cart',
            event_random < 98, 'purchase',
            'refund'
        ) AS event_type,

        toUInt64(1 + rand(2) % 100000) AS user_id,

        arrayElement(
            ['RU', 'US', 'GB', 'DE', 'FR', 'CN'],
            1 + rand(3) % 6
        ) AS country,

        rand(4) % 100 AS event_random,
        rand(5) / 4294967296.0 AS amount_random

    FROM numbers(10000000)
)
WHERE (SELECT count() FROM events) = 0;