-- 03_seed.sql — 10 000 000 строк за три месяца.
--
-- Вложенность в три SELECT не для красоты:
--  * внутри numbers(10000000) на каждую строку считаются СВОИ случайные значения
--    (rand() в ClickHouse вызывается на строку, но повторный вызов в том же выражении
--    даёт уже другое число — поэтому «вес» один раз материализуется в колонку w);
--  * event_type вычисляется из w, чтобы веса были неравномерными;
--  * amount зависит от уже готового event_type, поэтому ещё один уровень.
--
-- Распределение amount — логнормальное: exp(3.4 + 0.9*randNormal(0,1)).
-- Медиана ~30, хвост уходит в тысячи — как реальные чеки.
-- У view/click/add_to_cart/login денег нет по смыслу события.

INSERT INTO analytics.events
SELECT
    event_time,
    event_type,
    user_id,
    country,
    if(event_type IN ('purchase', 'refund'),
       toDecimal64(round(exp(3.4 + 0.9 * randNormal(0, 1)), 2), 2),
       toDecimal64(0, 2)) AS amount
FROM
(
    SELECT
        event_time,
        user_id,
        country,
        multiIf(w < 55, 'view',
                w < 80, 'click',
                w < 90, 'add_to_cart',
                w < 97, 'purchase',
                w < 99, 'refund',
                'login') AS event_type
    FROM
    (
        SELECT
            toDateTime('2026-09-01 00:00:00') + toIntervalSecond(rand() % 7776000) AS event_time,
            rand() % 100    AS w,
            (rand() % 100000) + 1 AS user_id,
            arrayElement(['RU', 'DE', 'US', 'BR', 'IN', 'KZ'], (rand() % 6) + 1) AS country
        FROM numbers(10000000)
    )
);
