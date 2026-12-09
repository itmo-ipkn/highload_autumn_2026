SELECT
    throwIf(count() != 10000000, 'Expected 10 million events'),
    throwIf(uniqExact(toYYYYMM(event_time)) != 3, 'Expected three months'),
    throwIf(min(event_time) < toDateTime('2026-09-01 00:00:00', 'UTC')
        OR max(event_time) >= toDateTime('2026-12-01 00:00:00', 'UTC'), 'Unexpected event time'),
    throwIf(min(user_id) != 1 OR max(user_id) != 100000, 'Unexpected user ID range'),
    throwIf(uniqExact(event_type) != 5, 'Expected five event types'),
    throwIf(countIf(event_type NOT IN ('view', 'click', 'add_to_cart', 'purchase', 'refund')) != 0,
        'Unknown event type'),
    throwIf(countIf(event_type IN ('view', 'click') AND amount != 0) != 0,
        'Views and clicks must have zero amount')
FROM lab.events;

SELECT
    count() AS rows,
    min(event_time) AS first_event,
    max(event_time) AS last_event,
    min(user_id) AS min_user_id,
    max(user_id) AS max_user_id
FROM lab.events;

SELECT toYYYYMM(event_time) AS month, count() AS rows
FROM lab.events
GROUP BY month
ORDER BY month;

SELECT event_type, count() AS rows, round(count() * 100.0 / 10000000, 2) AS percent
FROM lab.events
GROUP BY event_type
ORDER BY rows DESC;
