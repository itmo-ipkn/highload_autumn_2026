-- Сортируем данные небольшими блоками, пока параллельно стартует Hadoop.
SET max_threads = 2;
SET min_insert_block_size_rows = 500000;

INSERT INTO default.events (event_time, event_type, user_id, country, amount)
WITH
    toDateTime('2026-01-01 00:00:00', 'UTC') AS start_time,
    dateDiff('second', start_time, addMonths(start_time, 3)) AS seconds_in_quarter,
    rand() % 100 AS event_bucket,
    rand(1) % 1000 AS price_seed
SELECT
    start_time + toIntervalSecond(rand(2) % seconds_in_quarter),
    multiIf(
        event_bucket < 55, 'view',
        event_bucket < 80, 'click',
        event_bucket < 92, 'add_to_cart',
        event_bucket < 99, 'purchase',
        'refund'
    ) AS event_type,
    1 + rand(3) % 100000,
    ['AM', 'BR', 'CN', 'IN', 'KZ', 'RU'][1 + rand(4) % 6],
    -- Квадрат равномерной величины даёт больше небольших сумм. Считаем в копейках.
    if(event_type IN ('view', 'click'), 0, toDecimal64(price_seed * price_seed + 1, 2) / 100)
FROM numbers(10000000)
-- После прерванной загрузки дополняем таблицу до 10 млн строк.
WHERE number >= (SELECT count() FROM default.events);
