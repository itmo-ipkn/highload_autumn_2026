-- Часть 2.5: три запроса из задания (запускаются от analyst_ro через clickhouse-client
-- с паролем из .env или от default — пароль там уже задан, не пустой)

-- (a) число событий по event_type и toStartOfHour(event_time)
SELECT
    toStartOfHour(event_time) AS hour,
    event_type,
    count() AS events
FROM events
GROUP BY hour, event_type
ORDER BY hour, event_type;

-- (b) топ-10 пользователей по сумме amount среди purchase
SELECT
    user_id,
    sum(amount) AS total_amount
FROM events
WHERE event_type = 'purchase'
GROUP BY user_id
ORDER BY total_amount DESC
LIMIT 10;

-- (c) quantiles(0.5, 0.9, 0.99)(amount) по странам
SELECT
    country,
    quantiles(0.5, 0.9, 0.99)(amount) AS amount_quantiles
FROM events
GROUP BY country
ORDER BY country;
