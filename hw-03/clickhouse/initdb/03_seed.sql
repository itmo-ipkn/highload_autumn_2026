-- 10 млн событий за сентябрь — ноябрь 2026 (91 день).
-- У каждого столбца свой аргумент rand(N): иначе ClickHouse посчитает одинаковые
-- вызовы rand() один раз на строку, и столбцы окажутся зависимыми.
INSERT INTO default.events (event_time, event_type, user_id, country, amount)
WITH
    rand(1) % 100 AS type_roll,
    rand(2) % 100 AS country_roll,
    multiIf(type_roll < 60, 'view',          -- 60 %
            type_roll < 85, 'click',         -- 25 %
            type_roll < 93, 'add_to_cart',   --  8 %
            type_roll < 98, 'purchase',      --  5 %
                            'refund') AS type  --  2 %
SELECT
    toDateTime('2026-09-01 00:00:00', 'UTC') + rand(3) % (91 * 86400) AS event_time,
    type AS event_type,
    1 + rand(4) % 100000 AS user_id,
    multiIf(country_roll < 40, 'RU',
            country_roll < 60, 'KZ',
            country_roll < 72, 'BY',
            country_roll < 82, 'DE',
            country_roll < 90, 'US',
            country_roll < 96, 'TR',
                               'CN') AS country,
    if(type IN ('view', 'click'),
       toDecimal64(0, 2),
       toDecimal64(least(randLogNormal(3.5, 1.0), 1000000), 2)) AS amount
FROM numbers(10000000);
