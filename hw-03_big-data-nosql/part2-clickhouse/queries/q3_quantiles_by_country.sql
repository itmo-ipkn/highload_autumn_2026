SELECT
    country,
    count() AS paid_events,
    quantiles(0.5, 0.9, 0.99)(amount) AS q50_q90_q99
FROM events
WHERE amount > 0
GROUP BY country
ORDER BY country;