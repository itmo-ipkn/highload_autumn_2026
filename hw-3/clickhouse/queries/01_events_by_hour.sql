SELECT
    event_type,
    toStartOfHour(event_time) AS event_hour,
    count() AS events_count
FROM default.events
GROUP BY event_type, event_hour
ORDER BY event_hour, event_type
LIMIT 20;
