-- Число событий по типу и часу (всего 5 типов × 2184 часа строк; показываем первые 20).
SELECT
    toStartOfHour(event_time) AS hour,
    event_type,
    count() AS events
FROM events
GROUP BY hour, event_type
ORDER BY hour, events DESC
LIMIT 20;
