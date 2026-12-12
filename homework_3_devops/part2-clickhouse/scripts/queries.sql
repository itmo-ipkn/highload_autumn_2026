-- Три запроса задания. Запускать под analyst_ro (readonly), чтобы заодно проверить права.
--
--   docker compose exec clickhouse clickhouse-client \
--     --user analyst_ro --password analyst_ro_2026 --multiquery < /scripts/queries.sql

-- 1. События по типу и часу.
--    ORDER BY начинается с event_type, поэтому фильтр по типу (при его наличии) идёт
--    по первичному ключу, а toStartOfHour группирует уже отобранные гранулы.
SELECT
    event_type,
    toStartOfHour(event_time) AS hour,
    count()                   AS events
FROM analytics.events
WHERE event_time >= '2026-10-01 00:00:00'
  AND event_time <  '2026-10-01 06:00:00'
GROUP BY event_type, hour
ORDER BY hour, event_type;

-- 2. Топ-10 пользователей по сумме покупок.
SELECT
    user_id,
    count()      AS purchases,
    sum(amount)  AS total
FROM analytics.events
WHERE event_type = 'purchase'
GROUP BY user_id
ORDER BY total DESC
LIMIT 10;

-- 3. Квантили чека по странам (purchase).
SELECT
    country,
    count()                        AS purchases,
    quantiles(0.5, 0.9, 0.99)(amount) AS q50_q90_q99
FROM analytics.events
WHERE event_type = 'purchase'
GROUP BY country
ORDER BY country;
