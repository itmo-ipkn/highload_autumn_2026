-- 5.2 Top-10 users by total purchase amount
SELECT
    user_id,
    count() AS purchases,
    sum(amount) AS total_amount,
    round(avg(amount), 2) AS avg_check
FROM events
WHERE event_type = 'purchase'
GROUP BY user_id
ORDER BY total_amount DESC
LIMIT 10;
