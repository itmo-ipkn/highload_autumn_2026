SELECT
    country,
    count() AS events,
    quantiles(0.5, 0.9, 0.99)(amount) AS amount_quantiles
FROM events
WHERE amount > 0
GROUP BY country
ORDER BY country;
