INSERT INTO default.events (event_time, event_type, user_id, country, amount)
WITH
    rand(1) % 100 AS event_roll,
    multiIf(
        event_roll < 50, 'view',
        event_roll < 75, 'click',
        event_roll < 90, 'add_to_cart',
        event_roll < 98, 'purchase',
        'refund'
    ) AS kind,
    toUInt64(rand(4) % 10000) AS amount_roll,
    100 + intDiv(amount_roll * amount_roll * amount_roll, 10000000) AS amount_cents
SELECT
    addSeconds(toDateTime('2026-09-01 00:00:00'), number % (91 * 86400)),
    kind,
    1 + rand(2) % 100000,
    ['RU', 'DE', 'FR', 'US', 'BR', 'IN'][1 + rand(3) % 6],
    if(
        kind IN ('view', 'click'),
        toDecimal64(0, 2),
        toDecimal64(amount_cents, 0) * toDecimal64('0.01', 2)
    )
FROM numbers(10000000);
