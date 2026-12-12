SELECT
    event_type,
    toStartOfHour(event_time) AS event_hour,
    count() AS event_count
FROM default.events
GROUP BY event_hour, event_type
ORDER BY event_hour, event_type;

SELECT
    user_id,
    sum(amount) AS purchase_total
FROM default.events
WHERE event_type = 'purchase'
GROUP BY user_id
ORDER BY purchase_total DESC, user_id
LIMIT 10;

SELECT
    country,
    quantiles(0.5, 0.9, 0.99)(amount) AS amount_quantiles
FROM default.events
GROUP BY country
ORDER BY country;
