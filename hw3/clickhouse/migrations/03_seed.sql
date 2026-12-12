INSERT INTO default.events (event_time, event_type, user_id, country, amount)
SELECT
    toDateTime('2026-01-01 00:00:00', 'UTC') + toIntervalSecond(second_offset),
    event_type,
    user_id,
    country,
    toDecimal64(
        multiIf(event_type IN ('view', 'click'), 0,
                event_type = 'refund', -amount_cents,
                amount_cents),
        2
    ) / 100
FROM
(
    SELECT
        rand(number) % 7776000 AS second_offset,
        number % 100000 + 1 AS user_id,
        rand(number + 1) % 100 AS event_weight,
        multiIf(event_weight < 55, 'view',
                event_weight < 80, 'click',
                event_weight < 90, 'add_to_cart',
                event_weight < 98, 'purchase',
                'refund') AS event_type,
        ['RU', 'BE', 'KZ', 'KG', 'GE'][1 + rand(number + 2) % 5] AS country,
        toInt64(1 + rand(number + 3) % 1000) AS price_sample,
        intDiv(price_sample * price_sample, 20) + 1 AS amount_cents
    FROM numbers(10000000)
);
