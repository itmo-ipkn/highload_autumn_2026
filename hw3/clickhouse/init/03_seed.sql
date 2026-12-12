SET max_threads = 4;
SET max_insert_threads = 2;

INSERT INTO default.events
WITH
    rand(number) % 100 AS type_roll,
    multiIf(type_roll < 60, 'view', type_roll < 82, 'click',
            type_roll < 90, 'add_to_cart', type_roll < 98, 'purchase', 'refund') AS kind,
    (rand(number + 1) % 10000) / 10000. AS u,
    toInt64(100 + floor(50000 * pow(u, 3))) AS cents
SELECT
    toDateTime('2026-01-01 00:00:00', 'UTC') + number % (90 * 86400),
    kind,
    number % 100000 + 1,
    ['RU', 'KZ', 'AM', 'GE', 'BY'][1 + rand(number + 2) % 5],
    toDecimal64(if(kind IN ('view', 'click'), 0, cents), 2) / 100
FROM numbers(10000000);
