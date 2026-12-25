-- Число событий по event_type и toStartOfHour(event_time)
SELECT
    toStartOfHour(event_time) AS hour,
    event_type,
    count() AS events
FROM analytics.events
GROUP BY hour, event_type
ORDER BY hour, event_type
LIMIT 15  -- первые 3 часа × 5 типов; всего групп 11 040
FORMAT PrettyCompactMonoBlock;
