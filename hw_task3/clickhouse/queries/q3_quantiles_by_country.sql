-- 5.3 quantiles(0.5, 0.9, 0.99)(amount) per country.
-- view/click always have amount = 0 (85% of rows), so only money events are taken,
-- otherwise p50 would be 0 everywhere.
SELECT
    country,
    count() AS money_events,
    quantiles(0.5, 0.9, 0.99)(amount) AS q,
    q[1] AS p50,
    q[2] AS p90,
    q[3] AS p99
FROM events
WHERE amount > 0
GROUP BY country
ORDER BY money_events DESC;
