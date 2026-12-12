SELECT
    event_type,
    toStartOfHour(event_time) AS event_hour,
    count() AS events
FROM events
GROUP BY event_type, event_hour
ORDER BY event_type, event_hour;
