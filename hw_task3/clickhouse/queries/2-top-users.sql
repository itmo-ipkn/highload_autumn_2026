-- Топ-10 пользователей по сумме purchase
SELECT user_id, sum(amount) AS total
FROM events
WHERE event_type = 'purchase'
GROUP BY user_id
ORDER BY total DESC
LIMIT 10;