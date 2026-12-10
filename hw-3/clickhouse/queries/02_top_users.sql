SELECT user_id, sum(amount) AS total_amount
FROM hw3.events
WHERE event_type = 'purchase'
GROUP BY user_id
ORDER BY total_amount DESC, user_id
LIMIT 10;
