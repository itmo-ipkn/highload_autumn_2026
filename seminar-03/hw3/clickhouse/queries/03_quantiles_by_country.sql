-- Query 3: amount quantiles p50 / p90 / p99 per country over the three months.
-- Only rows with a non-zero amount participate, i.e. the monetary events.
SELECT
    country,
    count()                             AS monetary_rows,
    quantiles(0.5, 0.9, 0.99)(amount)  AS p50_p90_p99
FROM hw3.events
WHERE event_time >= '2026-09-01 00:00:00' AND event_time < '2026-12-01 00:00:00'
  AND amount > 0
GROUP BY country
ORDER BY country
FORMAT PrettyCompactMonoBlock;
