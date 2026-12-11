SELECT
    country,
    quantiles(0.5, 0.9, 0.99)(amount) AS amount_quantiles
FROM lab.events
GROUP BY country
ORDER BY country;
