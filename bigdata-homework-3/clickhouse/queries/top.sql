SELECT user_id, count() AS purchases, sum(amount) AS rental_total
FROM netinventory.events
WHERE event_type = 'purchase'
GROUP BY user_id
ORDER BY rental_total DESC, user_id
LIMIT 10;
