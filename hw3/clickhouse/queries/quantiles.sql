SELECT
    country,
    quantiles(0.5, 0.9, 0.99)(amount) AS percentiles
FROM default.events
GROUP BY country
ORDER BY country;
