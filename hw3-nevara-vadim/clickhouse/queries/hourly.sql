SELECT
    toStartOfHour(event_time) AS event_hour,
    event_type,
    count() AS event_count
FROM default.events
GROUP BY event_hour, event_type
ORDER BY event_hour, event_type;
