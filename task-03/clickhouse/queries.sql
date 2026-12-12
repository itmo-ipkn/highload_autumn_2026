SELECT event_type, toStartOfHour(event_time) AS hour, count() AS events
FROM homework.events
GROUP BY event_type, hour
ORDER BY hour, event_type;

SELECT user_id, sum(amount) AS purchase_amount
FROM homework.events
WHERE event_type = 'purchase'
GROUP BY user_id
ORDER BY purchase_amount DESC, user_id
LIMIT 10;

SELECT country, quantiles(0.5, 0.9, 0.99)(amount) AS amount_quantiles
FROM homework.events
GROUP BY country
ORDER BY country;
