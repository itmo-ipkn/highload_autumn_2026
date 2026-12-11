SELECT country, round(q[1], 2) AS p50, round(q[2], 2) AS p90, round(q[3], 2) AS p99
FROM
(
    SELECT country, quantiles(0.5, 0.9, 0.99)(amount) AS q
    FROM default.events
    GROUP BY country
)
ORDER BY country
