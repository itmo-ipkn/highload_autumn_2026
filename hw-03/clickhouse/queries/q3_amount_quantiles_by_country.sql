-- Квантили amount по странам. У view и click amount = 0 (85 % строк), поэтому медиана
-- по всем событиям нулевая; рядом — те же квантили только по событиям с деньгами.
SELECT
    country,
    count() AS events,
    quantiles(0.5, 0.9, 0.99)(amount) AS q50_q90_q99_all,
    quantilesIf(0.5, 0.9, 0.99)(amount, amount > 0) AS q50_q90_q99_paid
FROM events
GROUP BY country
ORDER BY events DESC;
