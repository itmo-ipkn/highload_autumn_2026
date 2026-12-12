SELECT user_id, sum(amount) AS total_purchase
FROM default.events
WHERE event_type = 'purchase'
GROUP BY user_id
ORDER BY total_purchase DESC, user_id
LIMIT 10;
