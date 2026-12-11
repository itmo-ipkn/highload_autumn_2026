INSERT INTO events (
    event_time,
    event_type,
    user_id,
    country,
    amount
)
SELECT
    now() - toIntervalSecond(rand() % (90 * 86400)) AS event_time,
    multiIf(
        r_type < 70, 'view',
        r_type < 90, 'click',
        r_type < 95, 'add_to_cart',
        r_type < 97, 'purchase',
        'refund'
    ) AS event_type,
    (rand() % 100000) + 1 AS user_id,
    arrayElement(country_codes, (rand() % length(country_codes)) + 1) AS country,
    if(
        r_type < 90,
        0,
        round(
            exp(
                6.5 + 1.1 * (
                    sqrt(-2 * log((rand(1) + 1) / 4294967297.0)) *
                    cos(2 * pi() * (rand(2) / 4294967296.0))
                )
            ),
            2
        )
    ) AS amount
FROM
(
    SELECT
        number,
        rand() % 100 AS r_type,
        ['RU', 'US', 'GB', 'FR'] AS country_codes
    FROM numbers(10000000)
);

-- Согласно вспомогательным источникам:
-- Логнормальное распределение для add_to_cart/purchase/refunds событий и 0 для view/click.
-- Используется метод Бокса — Мюллера для получения нормального распределения,
-- которое затем возводится в экспоненту (exp) для получения логнормального.
-- Параметры логнормального распределения: mu = 6.5 (~665 ед.), sigma = 1.1
