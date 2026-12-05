# ClickHouse Analytics Setup

## Запуск стенда

В корне репозитория выполните:

```bash
cp .env.example .env
```

В .env замените CLICKHOUSE_PASSWORD и ANALYST_RO_PASSWORD на свои пароли для пользователей `default` и `analyst_ro` соответственно.
Пароль ANALYST_RO_PASSWORD используется для генерации хэша и подключения к бд.

```bash
# Расчет хэша для пароля пользователя analyst_ro
printf '%s' 'ANALYST_RO_PASSWORD' | sha256sum
# В .env выставить значение в ANALYST_RO_SHA256

# Подстановка ANALYST_RO_SHA256 в шаблон и генерация sql скрипта initdb/02_users.sql
set -a && source .env && set +a 
envsubst '${ANALYST_RO_SHA256}' < initdb/02_users.sql.template > initdb/02_users.sql
```

Запуск стенда

```bash
# Сборка
docker compose up -d

# Проверка сервиса
docker compose logs clickhouse
docker compose ps
```

## Проверка квоты

```bash
docker compose exec -it clickhouse clickhouse-client \
  --user default \
  --password 'CLICKHOUSE_PASSWORD' \
  --database analytics
```

```sql
SELECT name, apply_to_all, apply_to_list, apply_to_except
FROM system.quotas
WHERE name = 'analyst_quota';

SELECT quota_name, duration, max_queries
FROM system.quota_limits
WHERE quota_name = 'analyst_quota';
```

![Скриншот 1](screenshots/1_analyst_quota.png)

![Скриншот 2](screenshots/2_analyst_quota.png)

## Queries

```bash
docker compose exec -it clickhouse clickhouse-client \
  --user analyst_ro \
  --password 'ANALYST_RO_PASSWORD' \
  --database analytics
```

```sql
SELECT * FROM analytics.events LIMIT 5;
```

![Скриншот 3](screenshots/3_db_check.png)

Строки упорядочены за счет ORDER BY, в столбцах event_type и country одинаковые значения.

Запросы в скрипте queries.sql

a. Число событий по event_type и toStartOfHour(event_time)
Добавлен лимит для ограничения отображения.

![Скриншот 4](screenshots/4_events_count.png)

b. Топ-10 пользователей по сумме amount среди purchase

![Скриншот 5](screenshots/5_top_10.png)

c. Квантили (0.5, 0.9, 0.99) суммы amount по странам
Так как view и click самые частые события и amount для них 0, то медиана (p50) - 0.

![Скриншот 6](screenshots/6_quantiles.png)
