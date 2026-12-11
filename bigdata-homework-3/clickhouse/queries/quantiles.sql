SELECT country, count() AS events, quantiles(0.5, 0.9, 0.99)(amount) AS rental_quantiles
FROM netinventory.events
GROUP BY country
ORDER BY country;
