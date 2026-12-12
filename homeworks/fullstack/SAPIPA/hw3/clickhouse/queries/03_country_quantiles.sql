SELECT
    country,
    quantiles(0.5, 0.9, 0.99)(amount) AS amount_p50_p90_p99
FROM default.events
GROUP BY country
ORDER BY country;
