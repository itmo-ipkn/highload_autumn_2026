-- a. Число событий по event_type и toStartOfHour(event_time)
SELECT
    toStartOfHour(event_time) AS event_hour,
    event_type,
    count() AS events_count
FROM analytics.events
GROUP BY
    event_hour,
    event_type
ORDER BY
    event_hour DESC,
    events_count DESC
LIMIT 20;

-- b. Топ-10 пользователей по сумме amount среди purchase
SELECT
    user_id,
    count() AS purchases_count,
    sum(amount) AS total_spent
FROM analytics.events
WHERE event_type = 'purchase'
GROUP BY user_id
ORDER BY total_spent DESC
LIMIT 10;

-- c. Квантили (0.5, 0.9, 0.99) суммы amount по странам
SELECT
    country,
    count() AS paid_events,
    quantiles(0.5, 0.9, 0.99)(amount) AS amount_quantiles
FROM analytics.events
GROUP BY country
ORDER BY paid_events DESC;
