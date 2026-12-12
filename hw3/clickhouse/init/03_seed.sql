INSERT INTO default.events (event_time, event_type, user_id, country, amount)
SELECT
    toDateTime('2026-09-01 00:00:00', 'UTC') + toIntervalSecond(rand(1) % (91 * 86400)),
    multiIf(bucket < 45, 'view', bucket < 70, 'click', bucket < 85, 'add_to_cart',
            bucket < 97, 'purchase', 'refund') AS kind,
    1 + rand(2) % 100000,
    ['RU', 'KZ', 'AM', 'BY', 'GE', 'UZ'][1 + rand(3) % 6],
    if(kind IN ('view', 'click'), toDecimal64(0, 2),
       toDecimal64(1 + 14999 * pow(rand(4) / 4294967296.0, 3), 2))
FROM (SELECT rand(5) % 100 AS bucket FROM numbers(10000000))
SETTINGS max_threads = 4, max_insert_threads = 2;
