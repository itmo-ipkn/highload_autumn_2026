SELECT
    event_type,
    toStartOfHour(event_time) AS hour,
    count() AS cnt
FROM analytics.events
GROUP BY event_type, hour
ORDER BY hour, event_type;