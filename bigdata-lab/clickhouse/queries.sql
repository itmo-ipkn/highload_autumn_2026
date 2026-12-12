SELECT
    toStartOfHour(event_time) AS event_hour,
    event_type,
    count() AS events_count
FROM default.events
GROUP BY event_hour, event_type
ORDER BY event_hour, event_type
LIMIT 15;

SELECT
    user_id,
    sum(amount) AS total_amount
FROM default.events
WHERE event_type = 'purchase'
GROUP BY user_id
ORDER BY total_amount DESC, user_id
LIMIT 10;

SELECT
    country,
    quantiles(0.5, 0.9, 0.99)(amount) AS amount_quantiles
FROM default.events
GROUP BY country
ORDER BY country;
