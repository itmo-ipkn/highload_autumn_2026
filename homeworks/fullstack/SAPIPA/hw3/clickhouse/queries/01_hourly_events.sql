SELECT
    toStartOfHour(event_time) AS hour,
    event_type,
    count() AS events
FROM default.events
GROUP BY hour, event_type
ORDER BY hour DESC, event_type;
