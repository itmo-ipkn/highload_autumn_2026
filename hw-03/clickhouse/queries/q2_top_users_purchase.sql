-- Топ-10 пользователей по сумме покупок.
SELECT
    user_id,
    sum(amount) AS total_amount,
    count() AS purchases
FROM events
WHERE event_type = 'purchase'
GROUP BY user_id
ORDER BY total_amount DESC
LIMIT 10;
