-- Часть 2.4: 10 000 000 строк через INSERT ... SELECT ... FROM numbers(10000000)
INSERT INTO events
SELECT
    -- равномерное время на 3 месяца: 2026-09-01 .. 2026-11-30
    toDateTime('2026-09-01 00:00:00')
      + (number % (90 * 86400))                                   AS event_time,
    -- неравномерные веса типов: view 40%, click 30%, add_to_cart 15%, purchase 10%, refund 5%
    multiIf(
        r % 100 < 40, 'view',
        r % 100 < 70, 'click',
        r % 100 < 85, 'add_to_cart',
        r % 100 < 95, 'purchase',
        'refund')                                                 AS event_type,
    1 + number % 100000                                           AS user_id,
    -- страны с перекосом (как типы — неравномерно)
    multiIf(
        r % 100 < 45, 'RU',
        r % 100 < 70, 'US',
        r % 100 < 85, 'DE',
        r % 100 < 95, 'FR',
        'BR')                                                     AS country,
    -- amount: view/click = 0; для остальных логнормальное распределение
    -- (экспонента от нормального шума, обрезанная сверху разумным пределом)
    if(event_type IN ('view', 'click'),
       toDecimal(0.00, 2),
       toDecimal(round(least(10000.00, exp(rand() % 100 / 100.0 * 3.0) * 1.5)), 2)) AS amount
FROM numbers(10000000)
SETTINGS max_threads = 4;
