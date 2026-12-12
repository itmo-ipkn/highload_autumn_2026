SELECT
    user_id,
    sum(amount) AS purchase_total
FROM default.events
WHERE event_type = 'purchase'
GROUP BY user_id
ORDER BY purchase_total DESC, user_id
LIMIT 10;
