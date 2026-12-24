-- 03_seed.sql : 10 000 000 events across 3 months (Jul-Sep 2026)
-- Weighted event types via rand(), lognormal-like amount (0 for view/click)
INSERT INTO analytics.events
SELECT
    event_time,
    event_type,
    user_id,
    country,
    CAST(
        if(event_type IN ('view', 'click'), 0,
           least(99999999.99, round(exp(3.0 + 1.2 * randNormal(0, 1)), 2)))
        AS Decimal(12, 2)
    ) AS amount
FROM
(
    SELECT
        toDateTime('2026-07-01 00:00:00') + toUInt32(rand() % 7948800) AS event_time,
        multiIf(r < 550, 'view',
                r < 800, 'click',
                r < 900, 'add_to_cart',
                r < 980, 'purchase',
                         'refund') AS event_type,
        1 + toUInt64(rand() % 100000) AS user_id,
        arrayElement(['RU', 'US', 'DE', 'FR', 'GB', 'BR', 'IN', 'JP'],
                     1 + rand() % 8) AS country,
        rand() % 1000 AS r
    FROM numbers(10000000)
);
