-- Query 1: event count per type per hour of a day (2026-11-15).
-- Reads only partition 202611 (partition pruning) and uses the primary index
-- prefix event_type only for the optional filter; the hour grouping is on the
-- rows of the month. Shown as one row per hour with a column per type.
SELECT
    toStartOfHour(event_time)                AS hour,
    countIf(event_type = 'view')             AS view_events,
    countIf(event_type = 'click')            AS click_events,
    countIf(event_type = 'add_to_cart')      AS cart_events,
    countIf(event_type = 'purchase')         AS purchase_events,
    countIf(event_type = 'refund')           AS refund_events,
    count()                                  AS total_events,
    round(sum(amount), 2)                    AS total_amount
FROM hw3.events
WHERE event_time >= '2026-11-15 00:00:00' AND event_time < '2026-11-16 00:00:00'
GROUP BY hour
ORDER BY hour
FORMAT PrettyCompactMonoBlock;
