# Домашнее задание 3

Все команды — из каталога `hw-3`.

## Часть 1. Hadoop и MapReduce

### 1. Запуск HDFS

В `compose.yaml` настроил один NameNode и три DataNode на образе
`apache/hadoop:3.4.1`. Параметры:

- `dfs.replication=3`;
- `dfs.blocksize=16777216`, то есть 16 МБ;
- веб-интерфейс NameNode: [http://localhost:9870](http://localhost:9870).

Запуск:

```bash
docker compose up -d namenode datanode-1 datanode-2 datanode-3
docker compose ps
```

Проверка:

```bash
docker compose exec namenode hdfs dfsadmin -report
docker compose exec namenode hdfs getconf -confKey dfs.replication
docker compose exec namenode hdfs getconf -confKey dfs.blocksize
```

### 2. Генерация и загрузка CSV

Для генерации написал `scripts/generate_events.py`. Он создаёт файл
`data/events.csv` с полями `event_id`, `user_id`, `type`, `produced_at` и
`amount`.

```bash
python3 scripts/generate_events.py
```

Получился файл примерно на 220 МБ с 4,4 млн событий. Для view и click сумма
равна нулю, для остальных типов она случайная. Сам CSV не добавлен в Git из-за
размера, его можно создать заново этой командой.

Загрузка через init-сервис:

```bash
docker compose run --rm hdfs-init
```

Проверка блоков и реплик:

```bash
docker compose exec namenode hdfs dfs -ls -h /data/events.csv
docker compose exec namenode hdfs fsck /data/events.csv -files -blocks -locations
```

При первой загрузке получил только два блока по 128 МБ. Оказалось, init-контейнер
не получил настройку `dfs.blocksize` и использовал значение по умолчанию. Добавил
ему ту же конфигурацию, что у остальных HDFS-сервисов, и загрузил файл ещё раз.
После этого получилось 14 блоков, у каждого по три реплики.

![Блоки CSV и расположение реплик](screenshots/1.png)

### 3. MapReduce

Использовал Hadoop Streaming и два небольших Python-скрипта:

- `mapreduce/mapper.py` читает CSV и выдаёт `type`, число событий и `amount`;
- `mapreduce/reducer.py` складывает значения по типам;
- этот же reducer работает как combiner.

Битые строки пропускаются и учитываются в счётчике `EventData.MalformedRows`.
На тестовом файле с двумя битыми строками получил `MalformedRows=2`. В основном
CSV битых строк нет.

Запуск без combiner:

```bash
docker compose exec namenode sh /opt/mapreduce/run_job.sh without-combiner
```

Запуск с combiner:

```bash
docker compose exec namenode sh /opt/mapreduce/run_job.sh with-combiner
```

Результат:

```bash
docker compose exec namenode hdfs dfs -cat /output/events-with-combiner/part-00000
```

В обоих запусках результат одинаковый:

```text
add_to_cart  529030   17483955.81
click        1100757  0.00
purchase     352482   11664363.00
refund       220613   7318253.51
view         2203752  0.00
```

#### Сравнение combiner

| Счётчик | Без combiner | С combiner |
|---|---:|---:|
| Map output records | 4 406 634 | 4 406 634 |
| Combine output records | 0 | 70 |
| Reduce input records | 4 406 634 | 70 |

`Map output records` не изменился, потому что mapper в обоих случаях делает одну
и ту же работу. Combiner объединяет записи после mapper. У меня 14 map-заданий и
5 типов событий, поэтому после combiner остаётся `14 × 5 = 70` записей. В reducer
попадает намного меньше данных, а итог не меняется.

![MapReduce без combiner](screenshots/2.png)

![MapReduce с combiner](screenshots/3.png)

### 4. Остановка DataNode

Чтобы не ждать стандартные 10 минут, уменьшил время обнаружения отказа через
`dfs.namenode.heartbeat.recheck-interval=10000`.

#### Гипотеза до эксперимента

Ожидал, что после остановки `datanode-3` у каждого блока останется по две
реплики. В `fsck` должно появиться 14 under-replicated blocks, но чтение и
MapReduce должны работать, потому что данные ещё есть на двух узлах. После
возврата DataNode репликация должна снова стать равной трём.

#### Что получилось

- NameNode показал два live DataNode и один dead.
- Для всех 14 блоков было `Live_repl=2` и `Under-replicated blocks: 14`.
- `Missing blocks` и `Corrupt blocks` остались равными нулю.
- Чтение CSV вернуло все 4 406 635 строк вместе с заголовком.
- MapReduce завершился успешно и выдал тот же результат.
- После запуска `datanode-3` снова стало три реплики и ноль under-replicated
  blocks.

`Status: HEALTHY` во время остановки означает, что сами данные не потерялись.
Уменьшилось только число доступных копий.

![Under-replicated blocks после остановки DataNode](screenshots/4.png)

![Чтение и MapReduce с двумя DataNode](screenshots/5.png)

![Восстановление репликации](screenshots/6.png)

## Часть 2. ClickHouse

### 1. Настройка и заполнение

Использовал образ `clickhouse/clickhouse-server:24.8.14.39`, том
`clickhouse-data` и порты `8123` и `9000`. Порт NameNode на хосте пришлось
перенести на `19000`, чтобы он не пересекался с ClickHouse.

SQL-файлы применяются по именам в нужном порядке:

1. `01_schema.sql` — таблица;
2. `02_users.sql` — пользователь, профиль и квота;
3. `03_seed.sql` — данные.

Запуск:

```bash
docker compose up -d --wait clickhouse
```

В таблице `events` используется MergeTree, партиционирование по месяцу и
`ORDER BY (event_type, event_time, user_id)`. Он подходит запросам по типу события
и времени.

Для `analyst_ro` пароль `analyst123` хранится в виде SHA-256-хеша. Добавил:

- `readonly=1`;
- `max_memory_usage` — 2 ГБ;
- `max_execution_time=30`;
- квоту на 100 запросов в час;
- право `SELECT` на таблицу.

Пароль `default` задан через `CLICKHOUSE_PASSWORD` в `compose.yaml` и отличается
от пустого.

В `03_seed.sql` используется `INSERT ... SELECT ... FROM numbers(10000000)`.
Проверил:

```text
rows:       10000000
min_time:   2026-09-01 00:00:00
max_time:   2026-11-30 23:59:59
user_id:    1..100000
partitions: 202609, 202610, 202611
```

Типы событий выбрал с разными весами: view 50%, click 25%, add_to_cart 12%,
purchase 8%, refund 5%. Для view и click amount равен нулю, для остальных суммы
распределены неравномерно. Заодно проверил, что `analyst_ro` может читать
таблицу, но не может делать INSERT.

### 2. Запросы

Запросы — в `clickhouse/queries`. В первом оставил `LIMIT 25`, чтобы
результат поместился на скриншоте.

Число событий по типу и часу:

```bash
docker compose exec -T clickhouse clickhouse-client \
  --user analyst_ro --password analyst123 --format PrettyCompact \
  < clickhouse/queries/01_events_by_hour.sql
```

![Число событий по типу и часу](screenshots/7.png)

Топ-10 пользователей по сумме purchase:

```bash
docker compose exec -T clickhouse clickhouse-client \
  --user analyst_ro --password analyst123 --format PrettyCompact \
  < clickhouse/queries/02_top_purchase_users.sql
```

![Топ-10 пользователей по purchase](screenshots/8.png)

Квантили amount по странам:

```bash
docker compose exec -T clickhouse clickhouse-client \
  --user analyst_ro --password analyst123 --format PrettyCompact \
  < clickhouse/queries/03_country_quantiles.sql
```

В массиве — квантили `[0.5, 0.9, 0.99]`. Медиана равна нулю, потому что
75% событий — это view и click с нулевым amount. При повторном запуске числа
могут немного отличаться, так как `quantiles()` считает приближённо.

![Квантили amount по странам](screenshots/9.png)

## Часть 3. Redis

### 1. Настройка

Redis запущен на `redis:7.2.5-bookworm`. Настройки находятся в
`redis/redis.conf`, а данные сохраняются в томе `redis-data`.

```text
appendonly yes
appendfsync everysec
maxmemory 128mb
maxmemory-policy noeviction
```

AOF включил для восстановления после перезапуска. Проверил на счётчиках — после
перезапуска Redis их значения сохранились.

Выбрал `noeviction`, чтобы Redis не удалял счётчики rate limiter при нехватке
памяти. Иначе удалённый счётчик начал бы отсчёт заново, и пользователь мог бы
превысить лимит.

### 2. Rate limiter на INCR + EXPIRE

Сценарий — `redis/rate_limiter_load.py`. Для каждого пользователя есть
ключ `rate:demo:<user_id>`:

1. `INCR` увеличивает счётчик.
2. После первого запроса `EXPIRE` задаёт окно в 60 секунд.
3. До 100 запросов разрешаются, остальные отклоняются.

Нагрузочный запуск:

```bash
python3 redis/rate_limiter_load.py \
  --operations 5000 --users 20 --limit 100 --window 60 --workers 20 --reset
```

20 пользователей отправляют по 250 запросов. При лимите 100 получилось ровно:

```text
Allowed: 2000 (expected 2000)
Blocked: 3000 (expected 3000)
Stored counters verified: True
Result: PASS
```

При первой проверке `INFO keyspace` вывод был пустым. Сначала подумал,
что нагрузка не записалась, но оказалось, что уже истёк TTL и Redis удалил
счётчики. После повторного запуска сразу проверил ключи и увидел 20 счётчиков
со значением 250 и оставшийся TTL.

![Настройки Redis](screenshots/10.png)

![Rate limiter под нагрузкой](screenshots/11.png)

![Счётчики и TTL после нагрузки](screenshots/12.png)
