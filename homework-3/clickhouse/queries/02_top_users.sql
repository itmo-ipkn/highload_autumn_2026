SELECT
    user_id,
    sum(amount) AS total,
    count() AS purchases
FROM events
WHERE event_type = 'purchase'
GROUP BY user_id
ORDER BY total DESC
LIMIT 10;
