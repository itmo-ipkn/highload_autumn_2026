-- Часть 2.4: 10 000 000 строк через INSERT ... SELECT ... FROM numbers(10000000)
INSERT INTO events
SELECT
    toDateTime('2026-09-01 00:00:00')
      + (number % (90 * 86400))                                     AS event_time,
    -- детерминированный «рандом»: (number * 7919) % 100 = 0..99, веса устойчивы при перезапусках
    multiIf(
        (number * 7919) % 100 < 40, 'view',
        (number * 7919) % 100 < 70, 'click',
        (number * 7919) % 100 < 85, 'add_to_cart',
        (number * 7919) % 100 < 95, 'purchase',
        'refund')                                                   AS event_type,
    1 + number % 100000                                             AS user_id,
    multiIf(
        (number * 7919) % 100 < 45, 'RU',
        (number * 7919) % 100 < 70, 'US',
        (number * 7919) % 100 < 85, 'DE',
        (number * 7919) % 100 < 95, 'FR',
        'BR')                                                       AS country,
    -- amount: view/click = 0; остальное — логнормальный шум exp(U(0, 2.97)) * 1.5
    if(event_type IN ('view', 'click'),
       toDecimal64(0, 2),
       toDecimal64(round(least(10000.00, exp(rand() % 100 / 100.0 * 3.0) * 1.5)), 2)) AS amount
FROM numbers(10000000)
SETTINGS max_threads = 4;
