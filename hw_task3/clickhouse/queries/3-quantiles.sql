-- Квантили сумм по странам
SELECT country, quantiles(0.5, 0.9, 0.99)(amount) AS q
FROM events
GROUP BY country
ORDER BY country;