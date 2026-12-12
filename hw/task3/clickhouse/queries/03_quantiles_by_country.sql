SELECT
    country,
    quantile(0.5)(amount)  AS median,
    quantile(0.9)(amount)  AS p90,
    quantile(0.99)(amount) AS p99
FROM events
GROUP BY country
ORDER BY country;
