#!/usr/bin/env bash
# Часть 2: обзор данных, три запроса от analyst_ro, права и квота.
# Квота analyst_ro (100 запросов в час) в конце исчерпывается - повторный запуск
# в течение часа упадёт на запросах, это ожидаемо.
set -euo pipefail
cd "$(dirname "$0")/.."
set -a
# shellcheck source=/dev/null
. ./.env
set +a

R=results/part2
mkdir -p "$R"
SUMMARY=results/summary.md

ch() {
  local user=$1 pass=$2
  shift 2
  docker compose exec -T clickhouse clickhouse-client --user "$user" --password "$pass" \
    --format "${FMT:-PrettyCompactMonoBlock}" "$@"
}
admin() { ch default "$CLICKHOUSE_PASSWORD" "$@"; }
analyst() { ch analyst_ro "$ANALYST_PASSWORD" "$@"; }
q() { cat "clickhouse/queries/$1"; }
section() { printf '\n== %s\n' "$*"; }
fail() { echo "::error::часть 2: $*"; exit 1; }

# после init сервер перезапускается: первые секунды соединения может не быть
for _ in $(seq 30); do admin -q 'SELECT 1' >/dev/null 2>&1 && break; sleep 2; done

{
  section "events: объём, период, пользователи"
  admin -q "SELECT count() AS rows, min(event_time) AS first, max(event_time) AS last,
      uniqExact(user_id) AS users, min(user_id) AS min_user, max(user_id) AS max_user FROM events"
  # псевдоним не называть amount: он перекроет столбец в countIf(amount = 0)
  section "типы: доли, суммы, нулевые amount"
  admin -q "SELECT event_type, count() AS events, round(100 * events / sum(events) OVER (), 2) AS pct,
      sum(amount) AS total_amount, countIf(amount = 0) AS zero_amount
      FROM events GROUP BY event_type ORDER BY events DESC"
  section "партиции toYYYYMM(event_time)"
  admin -q "SELECT partition, sum(rows) AS rows, count() AS parts,
      formatReadableSize(sum(bytes_on_disk)) AS on_disk
      FROM system.parts WHERE database = 'default' AND table = 'events' AND active
      GROUP BY partition ORDER BY partition"
} 2>&1 | tee "$R/0-overview.txt"

{
  section "q1 от analyst_ro: число строк результата"
  analyst -q "SELECT count() AS rows FROM ($(q q1_by_type_hour.sql))"
  section "q1: первые 15 строк"
  analyst --time -q "SELECT * FROM ($(q q1_by_type_hour.sql)) LIMIT 15"
  section "q1 в виде сводной таблицы: первые сутки"
  analyst -q "SELECT hour,
      sumIf(events, event_type = 'view') AS view, sumIf(events, event_type = 'click') AS click,
      sumIf(events, event_type = 'add_to_cart') AS add_to_cart,
      sumIf(events, event_type = 'purchase') AS purchase, sumIf(events, event_type = 'refund') AS refund
      FROM ($(q q1_by_type_hour.sql)) GROUP BY hour ORDER BY hour LIMIT 24"
} 2>&1 | tee "$R/1-q1.txt"

{
  section "q2 от analyst_ro: топ-10 по сумме purchase"
  analyst --time -q "$(q q2_top_purchase.sql)"
  section "q2: какие гранулы читаются (ключ сортировки начинается с event_type)"
  FMT=TSVRaw analyst -q "EXPLAIN indexes = 1 $(q q2_top_purchase.sql)"
} 2>&1 | tee "$R/2-q2.txt"

{
  section "q3 от analyst_ro: квантили amount по странам (amount > 0)"
  analyst --time -q "$(q q3_quantiles_country.sql)"
  section "q3 для сравнения: без фильтра и точные квантили (default)"
  admin -q "SELECT country, quantiles(0.5, 0.9, 0.99)(amount) AS all_rows,
      quantilesExactIf(0.5, 0.9, 0.99)(amount, amount > 0) AS exact_nonzero
      FROM events GROUP BY country ORDER BY count() DESC"
} 2>&1 | tee "$R/3-q3.txt"

{
  section "analyst_ro: профиль"
  analyst -q "SELECT currentUser() AS user, getSetting('readonly') AS readonly,
      getSetting('max_memory_usage') AS max_memory_usage,
      getSetting('max_execution_time') AS max_execution_time"
  section "как хранятся пароли"
  admin -q "SELECT name, auth_type, storage FROM system.users ORDER BY name"
  FMT=TSVRaw admin -q "SHOW CREATE USER analyst_ro"
  FMT=TSVRaw admin -q "SHOW CREATE SETTINGS PROFILE analyst_ro_profile"
  FMT=TSVRaw admin -q "SHOW CREATE QUOTA analyst_ro_quota"
  section "default без пароля"
  ch default "" -q "SELECT 1" 2>&1 || true
  section "INSERT от analyst_ro: прав на INSERT нет (GRANT только SELECT)"
  analyst -q "INSERT INTO events VALUES (now(), 'view', 1, 'RU', 0)" 2>&1 || true
  section "readonly = 1: временная таблица и смена настройки"
  analyst -q "CREATE TEMPORARY TABLE t (x UInt8)" 2>&1 || true
  analyst -q "SELECT count() FROM events SETTINGS max_execution_time = 300" 2>&1 || true
  section "квота: запросы analyst_ro к events до отказа"
  # запрос именно к таблице: SELECT 1 без FROM в квоту queries не засчитывается
  admin -q "SELECT queries, max_queries FROM system.quotas_usage WHERE quota_name = 'analyst_ro_quota'"
  n=0
  while [ "$n" -lt 150 ]; do
    n=$((n + 1))
    if ! out=$(analyst -q "SELECT count() FROM events" 2>&1); then
      echo "запрос $n в этом цикле: $out"
      break
    fi
  done
  admin -q "SELECT quota_name, start_time, end_time, queries, max_queries, errors
      FROM system.quotas_usage WHERE quota_name = 'analyst_ro_quota'"
} 2>&1 | tee "$R/4-access.txt"

# проверки
grep -q '10000000' "$R/0-overview.txt" || fail "в events не 10 000 000 строк"
grep -q '10920' "$R/1-q1.txt" || fail "q1: ожидалось 10 920 строк"
grep -q 'sha256_password' "$R/4-access.txt" || fail "analyst_ro не sha256_password"
grep -q 'ACCESS_DENIED' "$R/4-access.txt" || fail "INSERT от analyst_ro не отклонён"
grep -q 'READONLY' "$R/4-access.txt" || fail "readonly = 1 не действует"
grep -q 'QUOTA_EXCEEDED' "$R/4-access.txt" || fail "квота не сработала"
grep -q 'AUTHENTICATION_FAILED' "$R/4-access.txt" || fail "default пускает без пароля"

{
  echo "### Часть 2: ClickHouse"
  echo
  echo "* строк в events: 10 000 000, q1 - 10 920 строк"
  echo "* analyst_ro: sha256_password, INSERT - ACCESS_DENIED, readonly - READONLY, квота - $(grep -o 'запрос [0-9]*' "$R/4-access.txt") в цикле получил QUOTA_EXCEEDED"
  echo
} >>"$SUMMARY"
