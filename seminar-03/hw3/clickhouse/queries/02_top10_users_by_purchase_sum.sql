-- Query 2: top 10 users by the total purchase amount over the three months.
-- The primary index (event_type, event_time) makes `event_type = 'purchase'` a
-- prefix match, so only the purchase granules are read, then the rows of the
-- whole three-month range are grouped by user_id.
SELECT
    user_id,
    count()                    AS purchases,
    round(sum(amount), 2)      AS total_amount
FROM hw3.events
WHERE event_type = 'purchase'
  AND event_time >= '2026-09-01 00:00:00' AND event_time < '2026-12-01 00:00:00'
GROUP BY user_id
ORDER BY total_amount DESC
LIMIT 10
FORMAT PrettyCompactMonoBlock;
