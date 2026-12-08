# Часть 2: ClickHouse

Отдельный лабораторный стенд для [задания HW3/4](../../docs/ITMO-DDIA-2026-All-HW-4.md#часть-2-clickhouse). Команды ниже выполняются из `hw-3/clickhouse/`; нужен Docker Compose.

## Запуск

```bash
cd hw-3/clickhouse
docker compose up -d
docker compose logs -f clickhouse
```

При первом запуске образ применяет `init/01_schema.sql`, `init/02_users.sql`, `init/03_seed.sql` в порядке имён. Загрузка 10 млн строк может занять несколько минут. Выйдите из просмотра логов через Ctrl+C: контейнер продолжит работать. Готовность данных:

```bash
docker compose exec clickhouse clickhouse-client --password lab-default-2026 --query "SELECT count() FROM default.events"
```

Ожидаемое число — `10000000`. При следующем `docker compose up -d` именованный том `clickhouse_data` сохраняет таблицу и данные. Остановка без удаления тома: `docker compose down`. Для полного повторения опыта с пустого тома: `docker compose down -v`, затем `docker compose up -d`. Эта команда удаляет только том данного Compose-проекта.

Учебные пароли: `default` — `lab-default-2026`, `analyst_ro` — `lab-analyst-2026`. Их не следует использовать вне этого стенда. HTTP доступен на `localhost:8123`, нативный протокол — на `localhost:9000`.

## Таблица и данные

```bash
docker compose exec clickhouse clickhouse-client --password lab-default-2026 --query "SHOW CREATE TABLE default.events"
docker compose exec clickhouse clickhouse-client --password lab-default-2026 --query "SELECT toYYYYMM(event_time) AS month, count() FROM default.events GROUP BY month ORDER BY month"
docker compose exec clickhouse clickhouse-client --password lab-default-2026 --query "SELECT min(user_id), max(user_id), count() FROM default.events"
docker compose exec clickhouse clickhouse-client --password lab-default-2026 --query "SELECT event_type, count(), min(amount), max(amount) FROM default.events GROUP BY event_type ORDER BY count() DESC"
```

Таблица использует `MergeTree`, `PARTITION BY toYYYYMM(event_time)` и `ORDER BY (event_type, event_time, user_id)`. Тип и время стоят первыми, поскольку запрос по типу и часу и фильтр по `purchase` используют их; `user_id` замыкает ключ. Данные генерируются одним `INSERT ... SELECT ... FROM numbers(10000000)`: три месяца с сентября по ноябрь 2026 года, пользователи от 1 до 100000, пять типов с неравными частотами, несколько стран. Для `view` и `click` сумма нулевая; для остальных сумма имеет неравномерное распределение `10000 * U^4`, где `U` равномерно распределено между 0 и 1. При новом заполнении случайные значения будут другими.

## Пользователи

`analyst_ro` хранит SHA-256-хеш пароля, может читать `default.events`, но не менять таблицу. Профиль задаёт `readonly = 1`, память 2 000 000 000 байт и время запроса 30 секунд. Квота — не более 100 запросов за час. Проверка:

```bash
docker compose exec clickhouse clickhouse-client --password lab-default-2026 --query "SHOW CREATE USER analyst_ro"
docker compose exec clickhouse clickhouse-client --password lab-default-2026 --query "SHOW CREATE SETTINGS PROFILE analyst_profile"
docker compose exec clickhouse clickhouse-client --password lab-default-2026 --query "SHOW CREATE QUOTA analyst_quota"
docker compose exec clickhouse clickhouse-client --user analyst_ro --password lab-analyst-2026 --query "SELECT count() FROM default.events"
docker compose exec clickhouse clickhouse-client --user analyst_ro --password lab-analyst-2026 --query "INSERT INTO default.events VALUES (now(), 'view', 1, 'RU', 0)"
```

Последняя команда должна завершиться ошибкой: она демонстрирует запрет записи. Вход `default` без пароля также должен завершиться ошибкой.

## Аналитические запросы

```bash
docker compose exec -T clickhouse clickhouse-client --password lab-default-2026 < queries/01_events_by_hour.sql
docker compose exec -T clickhouse clickhouse-client --password lab-default-2026 < queries/02_top_purchase_users.sql
docker compose exec -T clickhouse clickhouse-client --password lab-default-2026 < queries/03_country_quantiles.sql
```

1. Число событий по типу и началу часа (`LIMIT 20` ограничивает только показ результата).

   ![Количество событий по типу и часу](results/01_events_by_hour.png)

2. Топ-10 пользователей по сумме `amount` среди покупок.

   ![Топ-10 пользователей по сумме покупок](results/02_top_purchase_users.png)

3. Квантили 0.5, 0.9 и 0.99 суммы по странам.

   ![Квантили amount по странам](results/03_country_quantiles.png)

Вверху первого снимка видна ожидаемая ошибка `ACCESS_DENIED` от предыдущей проверки записи пользователем `analyst_ro`. Почасовой запрос ниже выполнен успешно.
