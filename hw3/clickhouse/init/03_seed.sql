INSERT INTO default.events
WITH
    rand(1) % 100 AS roll,
    multiIf(roll < 55, 'view', roll < 80, 'click', roll < 92, 'add_to_cart',
            roll < 99, 'purchase', 'refund') AS kind,
    rand(2) / 4294967296.0 AS u,
    toUInt64(100 + floor(999900 * pow(u, 4))) AS cents
SELECT
    toDateTime('2026-01-01 00:00:00', 'UTC') + toIntervalSecond(rand(3) % (90 * 86400)),
    kind,
    1 + rand(4) % 100000,
    ['RU', 'KZ', 'AM', 'BY', 'GE', 'RS'][1 + rand(5) % 6],
    toDecimal64(if(kind IN ('view', 'click'), 0, cents), 2) / 100
FROM numbers(10000000)
WHERE (SELECT count() FROM default.events) = 0
SETTINGS max_threads = 3, max_insert_threads = 1;
