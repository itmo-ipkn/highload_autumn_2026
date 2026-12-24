-- Квантили amount (0.5, 0.9, 0.99) по странам
SELECT
    country,
    count() AS events,
    quantiles(0.5, 0.9, 0.99)(amount) AS q50_q90_q99
FROM analytics.events
GROUP BY country
ORDER BY country
FORMAT PrettyCompactMonoBlock;
