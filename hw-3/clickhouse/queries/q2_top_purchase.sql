-- Топ-10 пользователей по сумме amount среди purchase
SELECT
    user_id,
    sum(amount) AS purchase_amount,
    count() AS purchases
FROM events
WHERE event_type = 'purchase'
GROUP BY user_id
ORDER BY purchase_amount DESC
LIMIT 10
