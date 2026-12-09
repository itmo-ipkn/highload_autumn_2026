SELECT toStartOfHour(event_time) AS hour_utc, event_type, count() AS events
FROM default.events
GROUP BY hour_utc, event_type
ORDER BY hour_utc, event_type
