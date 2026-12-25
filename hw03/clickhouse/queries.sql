-- 1. All hourly groups in UTC. The demo script displays the first 15 rows.
SELECT toStartOfHour(event_time) AS hour_utc, event_type, count() AS events_count
FROM events
GROUP BY hour_utc, event_type
ORDER BY hour_utc, event_type;

-- 2. Rank buyers by the total amount of purchases only.
SELECT user_id, sum(amount) AS purchase_total
FROM events
WHERE event_type = 'purchase'
GROUP BY user_id
ORDER BY purchase_total DESC, user_id
LIMIT 10;

-- 3. Include zero amounts and compute the three quantiles in a single aggregate.
SELECT country, quantiles(0.5, 0.9, 0.99)(amount) AS p50_p90_p99
FROM events
GROUP BY country
ORDER BY country;
