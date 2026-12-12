-- 1. Количество событий по типам и часам
SELECT
    toStartOfHour(event_time) AS hour,
    event_type,
    count() AS events_count
FROM events
GROUP BY hour, event_type
ORDER BY hour, event_type;


-- 2. Топ-10 пользователей по сумме покупок
SELECT
    user_id,
    count() AS purchases_count,
    sum(amount) AS total_amount
FROM events
WHERE event_type = 'purchase'
GROUP BY user_id
ORDER BY total_amount DESC, user_id
LIMIT 10;


-- 3. Квантили денежных сумм по странам
SELECT
    country,
    quantiles(0.5, 0.9, 0.99)(amount) AS amount_quantiles
FROM events
GROUP BY country
ORDER BY country;