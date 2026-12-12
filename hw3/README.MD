# HW3. Большие данные и NoSQL

## Запуск

Требуется Docker Compose v2+ и свободные порты `9870`, `8123`, `9000`.

```sh
docker compose up -d
docker compose wait hadoop-init leaderboard
docker compose ps -a
```

- `hadoop-init` и `leaderboard` завершаются с `Exited (0)`.
- Для запросов к ClickHouse дождитесь статуса `healthy` (сидинг 10 млн строк занимает ~15–30 с).
- Web UI NameNode: `http://localhost:9870`. Остановка с сохранением томов: `docker compose down`.

---

## 1. Hadoop и MapReduce

- **Кластер:** 1 NameNode + 3 DataNode (`dn1`–`dn3`), `dfs.replication=3`, `dfs.blocksize=32 MiB` ([hdfs-site.xml](hadoop/hdfs-site.xml)).
- **Данные:** `hadoop-init` ([Events.java](hadoop/Events.java)) генерирует и загружает в HDFS `/events/events.csv` (6 200 000 строк, **232 126 964 байта**, поля `event_id,user_id,type,produced_at,amount`). Каждая 10 000-я строка испорчена (620 битых строк).

### Блоки и реплики

```sh
docker compose exec -T namenode hdfs fsck /events/events.csv -files -blocks -locations
```

Файл разбился на **7 блоков** (6 × 32 МиБ + 1 × 30,8 МБ), каждый реплицирован на `dn1`, `dn2`, `dn3`. Полный вывод: [before.txt](docs/hdfs/before.txt).

![Блоки и реплики HDFS](docs/blocks.png)

### MapReduce и влияние combiner

Маппер валидирует 5 полей, отбрасывает битые строки в счётчик `Quality.BAD_ROWS` и эмитит `(type, (1, amount))`. Сложение пар ассоциативно и коммутативно, поэтому `Sum` используется и как combiner, и как reducer.

```sh
docker compose run --rm --no-deps hadoop-init compare
```

| Счётчик | Без combiner | С combiner |
|---|---:|---:|
| `Map output records` | 6 199 380 | 6 199 380 |
| `Reduce input records` | 6 199 380 | 35 |
| `BAD_ROWS` | 620 | 620 |

**Почему есть разница:** `Map output records` считается до combiner, поэтому одинаков. Без combiner все 6 199 380 записей уходят в shuffle на reducer. С combiner каждый из 7 мапперов локально схлопывает пары по 5 типам событий, и на вход reducer приходит `7 × 5 = 35` записей. Итоговые файлы обеих задач совпадают побайтно.

![Сравнение счётчиков с combiner и без](docs/combiner.png)

### Отказ DataNode

**Гипотеза до эксперимента:** после остановки `dn3` и истечения heartbeat-таймаута все 7 блоков станут `under-replicated` (2 реплики из 3), но `missing blocks` останется `0`, статус — `HEALTHY`. Файл продолжит читаться с тем же SHA-256, а MapReduce выдаст те же агрегаты. На 2 узлах 3-ю реплику создать негде; после возврата `dn3` репликация вернётся к 3.

```sh
./failover.sh
```

**Результат:** `Under-replicated blocks`: `0 → 7 → 0`, `Missing blocks: 0`, SHA-256 до и после остановки совпал, MapReduce на 2 узлах дал идентичные агрегаты и `BAD_ROWS=620`. Полные отчёты: [before.txt](docs/hdfs/before.txt), [offline.txt](docs/hdfs/offline.txt), [restored.txt](docs/hdfs/restored.txt).

![Эксперимент с отказом DataNode](docs/failover.png)

---

## 2. ClickHouse

- **Сервис:** `clickhouse/clickhouse-server:25.8.4.13`, том `clickhouse:/var/lib/clickhouse`, порты `8123` и `9000`, init-скрипты в `/docker-entrypoint-initdb.d`.
- **Схема** ([01_schema.sql](clickhouse/init/01_schema.sql)): `default.events` на `MergeTree`, `PARTITION BY toYYYYMM(event_time)` (отсечение по месяцам), `ORDER BY (event_type, event_time, user_id)` (быстрая фильтрация по типу и времени, в т.ч. для `purchase`).
- **Доступ** ([02_users.sql](clickhouse/init/02_users.sql)): пользователь `analyst_ro` (пароль `hw3-reader`, хранится как SHA-256), `readonly = 1`, `max_memory_usage = 2 GB`, `max_execution_time = 30`, квота `100` запросов/час. Для `default` задан пароль `CH_PASSWORD` (по умолчанию `hw3-local-admin`).
- **Данные** ([03_seed.sql](clickhouse/init/03_seed.sql)): 10 000 000 строк через `numbers(10000000)` за 90 дней (январь–март 2026), `user_id` в `1..100 000`, веса `view`/`click`/`add_to_cart`/`purchase`/`refund` = 55/25/12/7/1%, `amount = 0` для `view` и `click` и степенное распределение (`pow(u, 4)`) для остальных.

Запросы выполняются от имени `analyst_ro`:

```sh
docker compose exec -T clickhouse clickhouse-client \
  --user analyst_ro --password hw3-reader --format PrettyCompact \
  --queries-file /queries/hourly.sql | head -n 25
```

### 1. События по `event_type` и `toStartOfHour(event_time)` ([hourly.sql](clickhouse/hourly.sql))

![События по часам и типам](docs/hourly.png)

### 2. Топ-10 пользователей по сумме `purchase` ([top.sql](clickhouse/top.sql))

![Топ-10 пользователей по покупкам](docs/top.png)

### 3. Квантили `amount` по странам ([quantiles.sql](clickhouse/quantiles.sql))

Медиана (`p50`) равна `0`, т.к. ~80% событий (`view` и `click`) имеют нулевую сумму.

![Квантили p50, p90, p99 по странам](docs/quantiles.png)

---

## 3. Redis

- **Конфиг** ([redis.conf](redis/redis.conf)): `redis:7.4.2-alpine`, том `redis:/data`, `appendonly yes`, `appendfsync everysec`, `maxmemory 128mb`, `maxmemory-policy noeviction`.
- **Выбор `noeviction`:** весь лидерборд хранится в одном ключе `hw3:leaderboard`. Любая политика вытеснения (`allkeys-lru` и т.д.) при нехватке памяти удалила бы весь рейтинг целиком. С `noeviction` Redis вернёт ошибку записи, но сохранит существующий рейтинг для чтения.
- **Сценарий:** лидерборд на sorted set (`ZADD GT`, `ZREVRANGE`). Скрипт [load.py](redis/load.py) запускает 8 потоков × 100 батчей × (50 `ZADD GT` + 1 `ZREVRANGE`) = **40 800 команд**, сверяет счётчики через `INFO commandstats` и проверяет всех пользователей против эталона в Python.

### Нагрузка

```sh
docker compose run --rm --no-deps leaderboard
```

40 800 команд выполнены за **0,338 с** (~120 749 cmd/s), проверены все 4 999 пользователей.

![Нагрузка и перцентили Redis](docs/load.png)

### Итоговый рейтинг

```sh
docker compose exec -T redis redis-cli ZCARD hw3:leaderboard
docker compose exec -T redis redis-cli ZREVRANGE hw3:leaderboard 0 9 WITHSCORES
```

![Топ-10 пользователей в Redis](docs/leaders.png)

### Проверка AOF после перезапуска

```sh
docker compose exec -T redis redis-cli CONFIG GET appendonly appendfsync maxmemory maxmemory-policy
docker compose exec -T redis redis-cli --raw ZREVRANGE hw3:leaderboard 0 -1 WITHSCORES | shasum -a 256
docker compose restart redis
until docker compose exec -T redis redis-cli ping | grep -q PONG; do sleep 1; done
docker compose exec -T redis redis-cli --raw ZREVRANGE hw3:leaderboard 0 -1 WITHSCORES | shasum -a 256
docker compose exec -T redis redis-cli INFO persistence | grep -E '^aof_(enabled|last_write_status|current_size):'
```

SHA-256 полной выгрузки до и после `docker compose restart redis` совпал.

![Проверка AOF и сохранности данных](docs/aof.png)
