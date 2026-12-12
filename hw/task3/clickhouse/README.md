# Часть 2. ClickHouse

## Запуск

```bash
cd clickhouse
docker compose up -d
```

## Аналитические запросы

SQL лежит в `queries/*.sql`. Команды ниже выполняются из каталога `clickhouse`
и печатают результат в `PrettyCompact`.

### Запрос 1. Число событий по `event_type` и `toStartOfHour(event_time)`

```bash
docker exec -i clickhouse clickhouse-client \
    --password 'secure_default_password_123' --multiquery --format PrettyCompact \
    < queries/01_events_by_type_hour.sql
```

Группирует события по типу и часу (`toStartOfHour`) — видно, как меняется
число событий во времени. В группировке 10 805 строк (≈ 90 дней × 24 часа ×
5 типов; первый и последний час неполные), `LIMIT 50` оставляет первые 50.


![Запрос 1](images/01_query1.png)

### Запрос 2. Топ-10 пользователей по сумме `amount` среди `purchase`

```bash
docker exec -i clickhouse clickhouse-client \
    --password 'secure_default_password_123' --multiquery --format PrettyCompact \
    < queries/02_top_purchase_users.sql
```


Суммирует `amount` только по `purchase` и берёт топ-10 пользователей — кто
принёс больше всего.

![Запрос 2](images/02_query2.png)

### Запрос 3. `quantile(0.5), quantile(0.9), quantile(0.99)(amount)` по странам

```bash
docker exec -i clickhouse clickhouse-client \
    --password 'secure_default_password_123' --multiquery --format PrettyCompact \
    < queries/03_quantiles_by_country.sql
```

Квантили 0.5/0.9/0.99 для `amount` по странам. Медиана = 0, потому что 80%
событий — `view`/`click` с `amount = 0`; p90/p99 показывают хвост платных
событий.

![Запрос 3](images/03_query3.png)
