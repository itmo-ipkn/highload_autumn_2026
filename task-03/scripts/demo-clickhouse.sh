#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

printf 'CLICKHOUSE: объём данных и топ покупателей\n\n'

timeout 20s docker compose exec -T clickhouse bash -c \
  'exec clickhouse-client --password "$CLICKHOUSE_PASSWORD" --multiquery --format PrettyCompactMonoBlock' <<'SQL'
SELECT
    count() AS total_events,
    min(event_time) AS first_event,
    max(event_time) AS last_event
FROM homework.events;

SELECT user_id, sum(amount) AS purchase_amount
FROM homework.events
WHERE event_type = 'purchase'
GROUP BY user_id
ORDER BY purchase_amount DESC, user_id
LIMIT 10;
SQL
