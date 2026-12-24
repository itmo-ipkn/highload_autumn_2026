-- Топ-10 пользователей по сумме amount среди purchase
SELECT
    user_id,
    count() AS purchases,
    sum(amount) AS total_amount
FROM analytics.events
WHERE event_type = 'purchase'
GROUP BY user_id
ORDER BY total_amount DESC
LIMIT 10
FORMAT PrettyCompactMonoBlock;
