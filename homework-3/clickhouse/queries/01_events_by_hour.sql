SELECT
    toStartOfHour(event_time) AS hour,
    event_type,
    count() AS events
FROM events
GROUP BY hour, event_type
ORDER BY hour, event_type
LIMIT 20;
