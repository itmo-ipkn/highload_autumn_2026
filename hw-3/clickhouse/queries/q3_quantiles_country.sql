-- Квантили amount по странам. view и click (80 % строк) с нулевой суммой без фильтра
-- дают медиану 0 во всех странах, поэтому считаем по ненулевым суммам.
-- quantiles приблизительный (reservoir sampling), точный - quantilesExact.
SELECT
    country,
    count() AS events,
    quantiles(0.5, 0.9, 0.99)(amount) AS amount_q50_q90_q99
FROM events
WHERE amount > 0
GROUP BY country
ORDER BY events DESC
