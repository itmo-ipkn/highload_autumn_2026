# ClickHouse: запуск и проверка

Все команды — из `homeworks/hw3`. Общий Compose уже включает `compose.clickhouse.yaml`. Для независимого запуска общий файл не нужен:

```sh
export COMPOSE_FILE=compose.clickhouse.yaml COMPOSE_PROJECT_NAME=hw3-ch-myexperiment
# Задать один раз, сохранить для повторного up (например, в локальном .env с правами 0600).
export CLICKHOUSE_PASSWORD="$(openssl rand -hex 24)"
export CLICKHOUSE_ANALYST_PASSWORD="$(openssl rand -hex 24)"
docker compose up -d --wait --wait-timeout 180 clickhouse
./scripts/clickhouse-check.sh
./scripts/clickhouse-analytics.sh
docker compose down                 # сохраняет данные
# Те же имя проекта, пароли и том:
docker compose up -d --wait --wait-timeout 180 clickhouse
./scripts/clickhouse-check.sh
```

Обязательны оба пароля. Порты привязаны к loopback: HTTP `CLICKHOUSE_HTTP_PORT` (8123), native `CLICKHOUSE_NATIVE_PORT` (9000); при конфликте задайте свободные. Скрипты используют `compose exec`, назначения портов им не нужны. `healthy` означает, что основной сервер отвечает и в `events` не менее 10 млн строк. Для диагностики: `docker compose logs clickhouse`.

Для шага ClickHouse в `make ready` используйте `./scripts/clickhouse-check.sh --ready`: он запускает тот же healthcheck от `default`, не расходуя квоту `analyst_ro`. Последующие вставки, в том числе за новый месяц, не нарушают готовность. На исходном seed запускайте полную проверку без `--ready`: она сверяет точные параметры seed и доли типов событий, а также проверяет доступ аналитика, его настройки, назначение квоты и запрет INSERT. При исчерпанной квоте полная проверка может не пройти до следующего часового интервала; это не означает, что сервер не готов.

**Цели общего Makefile:** `clickhouse-check` → `./scripts/clickhouse-check.sh`; `clickhouse-analytics` → `./scripts/clickhouse-analytics.sh`; `integration` → `go test -tags=integration -count=1 ./integration`. Только ClickHouse: `go test -tags=integration -count=1 -run '^TestClickHouseEvents$' ./integration`. Тест не требует запущенного Compose или паролей; проверен с `github.com/testcontainers/testcontainers-go v0.44.0`.

## Что происходит с данными

В образе `25.8.12.129` entrypoint применяет init только при первом запуске. Не задавайте `CLICKHOUSE_ALWAYS_RUN_INITDB_SCRIPTS` (даже `0` — непустая строка). После схемы `02_users.sh` передаёт SHA-256 пароля в `templates/02_users.sql` как параметр клиента; затем `03_seed.sql` делает один INSERT из `numbers(10000000)`. Пароль аналитика на существующем томе не меняется от редактирования `.env`.

В таблице `events` на движке `MergeTree` выражение `PARTITION BY toYYYYMM(event_time)` задаёт партиции по календарным месяцам. Внутри части данные упорядочены по `(event_type, event_time, user_id)`: при фильтре по `purchase` разреженный первичный индекс позволяет пропускать гранулы других типов. Саму группировку по `user_id` такой порядок не устраняет. Seed генерирует январь–март 2025 UTC; для денежных событий куб равномерной случайной величины даёт много малых и мало крупных сумм.

Если seed прерван, не повторяйте INSERT вручную: `MergeTree` не обеспечивает уникальности. Сначала проверьте логи и имя проекта. **Reset уничтожает данные**: только для собственного одноразового проекта используйте `docker compose down -v`, затем `up` с чистого тома. В общем стенде `make reset` может удалить и тома других частей; для обычной остановки нужен `make down` без `-v`.

## Наблюдения: два реальных запуска

Проверено 08.12.2026 в отдельном проекте `hw3ch5352651c7be2` на портах `38123/39000`. В первом запуске использован пустой том, во втором — тот же том после `down` без `-v`. [Первый протокол](../evidence/clickhouse/first.txt) и [повторная проверка с сообщением о пропуске init](../evidence/clickhouse/second.txt).

| Проверка | Первый и повторный запуск |
|---|---:|
| Строк / календарных месяцев | 10 000 000 / 3 |
| min / max user_id | 1 / 100 000 |
| view или click с ненулевой суммой | 0 |
| view / click / add_to_cart / purchase / refund, % | 55.016 / 25.005 / 9.982 / 8.003 / 1.993 |

От `analyst_ro` SELECT прошёл, INSERT получил `ACCESS_DENIED` (497). Отдельно проверены эффективные `readonly=1`, `max_memory_usage=2000000000` байт, `max_execution_time=30` секунд. От `default` подтверждены назначение квоты аналитику, интервал 3600 секунд и максимум 100 запросов; лимит намеренно не исчерпывали.

## Аналитика от analyst_ro

В [первом прогоне](../evidence/clickhouse/analytics.txt) и [после перезапуска](../evidence/clickhouse/analytics-second.txt) совпали число часовых групп и топ-10 покупателей. Оценки p90 и p99 различались между прогонами: [`quantiles`](https://clickhouse.com/docs/sql-reference/aggregate-functions/reference/quantiles) использует случайную выборку и может вернуть разные оценки на одних и тех же данных.

**По типу и часу:** всего 10 800 групп (90 дней × 24 часа × 5 типов). В выводе показаны первые 12 строк, ограничение применяется после выполнения SQL.

![SQL и часовые группы](../evidence/screenshots/04-ch-hourly.png)

**Топ-10 покупателей:** лидер — `57329`, сумма `8269.87`.

![SQL и топ покупателей](../evidence/screenshots/05-ch-top.png)

**Квантили по странам:** в обоих прогонах оценка p50 для `amount` равна нулю в каждой из шести стран. Доли нулевых значений по отдельным странам в этих запросах не вычислялись.

![SQL и квантили](../evidence/screenshots/06-ch-quantiles.png)
