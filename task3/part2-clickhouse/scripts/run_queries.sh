#!/usr/bin/env bash
# Часть 2: выполняет три контрольных запроса и сохраняет выводы в
# docs/clickhouse_q1..q3.txt. Запускается НА ХОСТЕ из папки part2-clickhouse.
set -euo pipefail

CH=(docker exec clickhouse-server clickhouse-client --password 'D3fau1t_N0tEmpty!2026')
mkdir -p ../docs

{ echo "=== Q1: число событий по event_type и toStartOfHour(event_time) ==="
  "${CH[@]}" --query "SELECT toStartOfHour(event_time) AS hour, event_type, count() AS cnt FROM hw.events GROUP BY hour, event_type ORDER BY hour DESC, event_type LIMIT 15 FORMAT PrettyCompact"
} > ../docs/clickhouse_q1.txt 2>&1

{ echo "=== Q2: топ-10 пользователей по сумме amount среди purchase ==="
  "${CH[@]}" --query "SELECT user_id, sum(amount) AS total_amount, count() AS purchases FROM hw.events WHERE event_type = 'purchase' GROUP BY user_id ORDER BY total_amount DESC LIMIT 10 FORMAT PrettyCompact"
} > ../docs/clickhouse_q2.txt 2>&1

{ echo "=== Q3: quantiles(0.5, 0.9, 0.99)(amount) по странам ==="
  "${CH[@]}" --query "SELECT country, quantiles(0.5, 0.9, 0.99)(amount) AS amount_quantiles FROM hw.events GROUP BY country ORDER BY country FORMAT PrettyCompact"
} > ../docs/clickhouse_q3.txt 2>&1

echo "QUERIES_DONE: см. ../docs/clickhouse_q1.txt .. q3.txt"
