-- События по типу и часу (первые 20 строк результата)
SELECT event_type, toStartOfHour(event_time) AS hour, count() AS events
FROM events
GROUP BY event_type, hour
ORDER BY hour, event_type
LIMIT 20;