SELECT country, quantiles(0.5, 0.9, 0.99)(amount) AS quantiles
FROM default.events
GROUP BY country
ORDER BY country;
