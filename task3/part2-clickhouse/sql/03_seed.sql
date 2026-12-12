-- 03_seed.sql: наполнение events 10 000 000 строк.
-- Время — 3 месяца (2026-09-01 .. 2026-11-30), user_id 1..100000,
-- типы событий с неравномерными весами (45/20/15/15/5 %),
-- amount — логнормальное распределение, для view/click amount = 0.
--
-- ВАЖНО: используем rand(<seed>) с РАЗНЫМИ salt'ами для независимых
-- случайных величин в одной строке (identical randCanonical() вызовы
-- ClickHouse схлопывает, и распределение ломается).
-- randNormal(0,1) даёт нормальное z, exp(0.8*z)*100 — логнормальное amount.

INSERT INTO hw.events
SELECT
    event_time,
    event_type,
    1 + cityHash64(number * 31 + 7) % 100000 AS user_id,
    country,
    if(event_type IN ('view', 'click'),
       toDecimal64(0, 2),
       greatest(toDecimal64(0.01, 2),
                round(toDecimal64(100 * exp(0.8 * z), 2)))
    ) AS amount
FROM
(
    SELECT
        number,
        toDate('2026-09-01')
          + INTERVAL floor(number / 111112) DAY
          + INTERVAL (rand(11) % 86400) SECOND AS event_time,
        multiIf(
            u1 < 0.45, 'view',
            u1 < 0.65, 'click',
            u1 < 0.80, 'add_to_cart',
            u1 < 0.95, 'purchase',
            'refund'
        ) AS event_type,
        multiIf(
            u2 < 0.35, 'RU',
            u2 < 0.60, 'KZ',
            u2 < 0.80, 'BY',
            u2 < 0.93, 'DE',
            'US'
        ) AS country,
        randNormal(0, 1) AS z
    FROM
    (
        SELECT
            number,
            rand(1) / 4294967296.0 AS u1,
            rand(2) / 4294967296.0 AS u2
        FROM numbers(10000000)
    )
)
