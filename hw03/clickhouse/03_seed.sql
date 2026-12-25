-- January through March 2026 in UTC. The scores are integer cents before conversion.
INSERT INTO default.events (event_time, event_type, user_id, country, amount)
WITH
    rand(1) % 100 AS roll,
    multiIf(roll < 60, 'view', roll < 85, 'click', roll < 94, 'add_to_cart',
            roll < 99, 'purchase', 'refund') AS kind,
    toUInt64(rand(2) % 10000) AS x,
    1 + intDiv(x * x, 100) AS cents
SELECT
    toDateTime('2026-01-01 00:00:00', 'UTC') + toIntervalSecond(rand(3) % (90 * 86400)),
    kind,
    toUInt64(1 + rand(4) % 100000),
    arrayElement(['RU', 'KZ', 'AM', 'BR', 'TR', 'IN'], 1 + rand(5) % 6),
    if(kind IN ('view', 'click'), toDecimal64(0, 2), toDecimal64(cents, 2) / 100)
FROM numbers(10000000)
WHERE (SELECT count() FROM default.events) = 0
SETTINGS max_threads = 3, max_insert_threads = 1;
