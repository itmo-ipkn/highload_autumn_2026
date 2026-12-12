-- 5.1 Number of events per event_type and hour
SELECT
    event_type,
    toStartOfHour(event_time) AS hour,
    count() AS events
FROM events
GROUP BY event_type, hour
ORDER BY hour, event_type;
