SELECT toStartOfHour(event_time) AS hour, event_type, count() AS events
FROM default.events GROUP BY hour, event_type ORDER BY hour, event_type;

SELECT user_id, sum(amount) AS total
FROM default.events WHERE event_type = 'purchase'
GROUP BY user_id ORDER BY total DESC, user_id LIMIT 10;

SELECT country, quantiles(0.5, 0.9, 0.99)(amount) AS percentiles
FROM default.events GROUP BY country ORDER BY country;
