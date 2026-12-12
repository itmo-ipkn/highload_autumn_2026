SELECT
    event_type,
    toStartOfHour(event_time) AS hour,
    count() AS event_count
FROM events
GROUP BY event_type, hour
ORDER BY hour, event_count DESC
LIMIT 50;
