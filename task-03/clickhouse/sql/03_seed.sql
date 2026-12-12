INSERT INTO analytics.events
SELECT
    toDateTime(
        toUInt32(toDateTime('2026-01-01 00:00:00'))
        + (number % (90 * 24 * 3600))
    ) AS event_time,
    multiIf(
        number % 100 < 50, 'view',
        number % 100 < 75, 'click',
        number % 100 < 80, 'add_to_cart',
        number % 100 < 95, 'purchase',
        'refund'
    ) AS event_type,
    1 + (number % 100000) AS user_id,
    arrayElement(
        ['US', 'DE', 'FR', 'GB', 'BR']::Array(String),
        1 + (cityHash64(number) % 8)
    ) AS country,
    toDecimal64(
        if(
            multiIf(
                number % 100 < 50, 'view',
                number % 100 < 75, 'click',
                number % 100 < 80, 'add_to_cart',
                number % 100 < 95, 'purchase',
                'refund'
            ) IN ('view', 'click'),
            0,
            least(exp(randNormal(3, 1.2)), 9999999.99)
        ),
        2
    ) AS amount
FROM numbers(10000000);
