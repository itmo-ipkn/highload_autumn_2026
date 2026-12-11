-- Число событий по event_type и часу (5 типов * 2184 часа = 10 920 строк)
SELECT
    toStartOfHour(event_time) AS hour,
    event_type,
    count() AS events
FROM events
GROUP BY hour, event_type
ORDER BY hour, event_type
