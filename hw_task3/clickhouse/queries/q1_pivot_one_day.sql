-- 5.1 (same aggregation, pivoted for one day to make the screenshot readable)
SELECT
    toStartOfHour(event_time) AS hour,
    countIf(event_type = 'view')        AS view,
    countIf(event_type = 'click')       AS click,
    countIf(event_type = 'add_to_cart') AS add_to_cart,
    countIf(event_type = 'purchase')    AS purchase,
    countIf(event_type = 'refund')      AS refund,
    count() AS total,
    bar(total, 0, 12000, 30) AS load
FROM events
WHERE toDate(event_time) = '2026-11-27'
GROUP BY hour
ORDER BY hour;
