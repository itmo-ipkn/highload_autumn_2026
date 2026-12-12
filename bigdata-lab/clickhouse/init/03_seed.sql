INSERT INTO default.events (event_time, event_type, user_id, country, amount)
WITH
    toDateTime('2026-09-01 00:00:00') AS period_start,
    toDateTime('2026-12-01 00:00:00') AS period_end,
    toUInt64(dateDiff('second', period_start, period_end)) AS period_seconds,
    ['RU', 'US', 'DE', 'FR', 'CN'] AS countries,
    rand('event_type') % 100 AS event_type_roll,
    rand('amount_factor_1') % 1000 + 1 AS amount_factor_1,
    rand('amount_factor_2') % 1000 + 1 AS amount_factor_2
SELECT
    period_start + toIntervalSecond(rand64('event_time') % period_seconds) AS event_time,
    CASE
        WHEN event_type_roll < 60 THEN 'view'
        WHEN event_type_roll < 85 THEN 'click'
        WHEN event_type_roll < 95 THEN 'add_to_cart'
        WHEN event_type_roll < 99 THEN 'purchase'
        ELSE 'refund'
    END AS event_type,
    toUInt64(rand('user_id') % 100000 + 1) AS user_id,
    countries[rand('country') % length(countries) + 1] AS country,
    if(
        event_type IN ('view', 'click'),
        toDecimal64(0, 2),
        toDecimal64(amount_factor_1 * amount_factor_2, 2) / 100
    ) AS amount
FROM numbers(10000000)
WHERE (SELECT count() FROM default.events) < 10000000;
