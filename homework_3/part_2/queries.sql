-- TASK 1
SELECT
    toStartOfHour(event_time),
    event_type,
    count(event_type)
FROM events
GROUP BY
    toStartOfHour(event_time),
    event_type
ORDER BY toStartOfHour(event_time) ASC
FORMAT PrettyCompact
SETTINGS output_format_pretty_max_rows = 50;


-- TASK 2
SELECT
    user_id,
    SUM(amount) AS total
FROM events
WHERE
    event_type='purchase'
GROUP BY user_id
ORDER BY total DESC
LIMIT 10;


-- TASK 3
SELECT
    country,
    event_type,
    quantiles(0.5, 0.9, 0.99)(amount)
FROM events
GROUP BY
    country,
    event_type
ORDER BY
    country ASC,
    event_type ASC;
