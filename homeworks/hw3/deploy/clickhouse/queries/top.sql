SELECT user_id, sum(amount) AS purchases
FROM default.events
WHERE event_type = 'purchase'
GROUP BY user_id
ORDER BY purchases DESC, user_id
LIMIT 10;
