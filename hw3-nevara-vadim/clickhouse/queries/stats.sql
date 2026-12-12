SELECT
    version() AS server_version,
    count() AS rows_count,
    min(user_id) AS min_user_id,
    max(user_id) AS max_user_id,
    min(toYYYYMM(event_time)) AS first_month,
    max(toYYYYMM(event_time)) AS last_month,
    uniqExact(toYYYYMM(event_time)) AS months,
    countIf(event_type IN ('view', 'click') AND amount != 0) AS invalid_amounts
FROM default.events;
