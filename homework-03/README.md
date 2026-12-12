# HW3. Большие данные и NoSQL

Учебный стек: HDFS (NameNode и три DataNode), ClickHouse и Redis.

## Автор

- Смирнов Дмитрий

## Требования

- Docker с Docker Compose v2;
- свободные порты `9870`, `8123`, `9000` и `6379`.

## Запуск

```bash
docker compose up -d --wait
docker compose ps
```

DataNode запускаются после старта NameNode и отправляют ему block report; healthcheck NameNode завершается после получения блоков и выхода из safe mode. Сервис `hdfs-init` ждет готовности всех четырех узлов. ClickHouse и Redis также имеют healthcheck.

Проверка сервисов:

```bash
# HDFS
docker compose exec namenode hdfs dfsadmin -report

# ClickHouse
docker compose exec clickhouse clickhouse-client \
  --password hw3-clickhouse \
  --query "SELECT version()"

# Redis
docker compose exec redis redis-cli -a hw3-redis PING
docker compose exec redis redis-cli -a hw3-redis \
  CONFIG GET appendonly maxmemory maxmemory-policy
```

Учебный пароль `default` в ClickHouse: `hw3-clickhouse`. Пароль задается через `CLICKHOUSE_PASSWORD`.

## Часть 1. Hadoop и HDFS

При `docker compose up` сервис `events-generator` создает CSV в именованном volume, затем `hdfs-init` загружает его в `/data/events.csv` и сохраняет отчет в `artifacts/hadoop/fsck.txt`.

Параметры сгенерированного файла:

- размер: 256 Mb;
- всего строк с событиями: **5 733 441**, из них корректных **5 733 384** и поврежденных **57**;
- поля: `event_id,user_id,type,produced_at,amount`;

Повторный запуск не дублирует данные: существующий CSV используется повторно, а загрузка пропускается при совпадении размеров локального и HDFS-файлов. Для изменения размера нужно пересоздать учебные volumes через `docker compose down -v`.

Проверка файла и отчета:

```bash
docker compose logs events-generator hdfs-init
docker compose exec namenode hdfs dfs -stat \
  'bytes=%b block_size=%o replication=%r path=%n' /data/events.csv
docker compose exec namenode hdfs fsck /data/events.csv -files -blocks -locations
docker compose exec namenode hdfs dfsadmin -report
```

Фактический результат `fsck`:

![fsck](docs/screenshots/FSCK_output.png.jpg)

### MapReduce и combiner

Mapper и reducer находятся в `hadoop/scripts/`. Mapper проверяет пять полей CSV, пропускает заголовок и поврежденные строки, а для последних увеличивает `EventQuality.MalformedRows`. Reducer суммирует количество и `amount` с использованием `Decimal`; тот же reducer применяется как combiner. Задача работает через Hadoop Streaming в `LocalJobRunner`, входные блоки читаются из распределенной HDFS.

Запуск двух экспериментов:

```bash
docker compose run --rm -e USE_COMBINER=0 mapreduce
docker compose run --rm -e USE_COMBINER=1 mapreduce
diff -u artifacts/hadoop/result-no-combiner.txt \
  artifacts/hadoop/result-with-combiner.txt
```

Фактический результат:

![noCombiner](docs/screenshots/map_reduce_wo_combiner.jpg)
![withCombiner](docs/screenshots/map_reduce_w_combiner.jpg)

`Map output records` одинаков, потому что этот счетчик фиксирует записи, созданные mapper, до локальной агрегации. Combiner схлопывает записи каждого типа внутри каждой из 16 map-задач: `16 × 5 = 80` записей поступает в reducer вместо 5 733 384. Это уменьшает shuffle и объем материализованных промежуточных данных, но не меняет итоговую агрегацию. Счетчик поврежденных строк совпал с числом 57 из метаданных генератора.

### Отказ DataNode

**Гипотеза**: После остановки `datanode3` NameNode по истечении heartbeat-таймаута отметит узел недоступным. Все 17 блоков файла станут under-replicated, в отчете `fsck` останется по две живые реплики вместо трех. Полное чтение файла и MapReduce продолжат работать благодаря репликам на `datanode1` и `datanode2`. После возврата `datanode3` его block report восстановит исходное число реплик, under-replicated blocks исчезнут, а файловая система вернется в `HEALTHY`.

Для ускорения учебного эксперимента используются `dfs.heartbeat.interval=3s` и `dfs.namenode.heartbeat.recheck-interval=5000` (мс);

Воспроизведение эксперимента:

```bash
# Исходное состояние: 17 блоков, у каждого Live_repl=3.
docker compose exec namenode hdfs fsck /data/events.csv -files -blocks -locations

# Остановка узла и ожидание его исключения из живых.
docker compose stop datanode3
sleep 45
docker compose exec namenode hdfs fsck /data/events.csv -files -blocks -locations

# Чтение всех байтов и запуск задачи при двух живых DataNode.
docker compose exec namenode bash -c \
  'set -o pipefail; hdfs dfs -cat /data/events.csv | wc -c'
docker compose run --rm --no-deps \
  -e USE_COMBINER=1 -e RUN_SUFFIX=datanode-failure mapreduce

# Возврат узла и проверка репликации.
docker compose start datanode3
docker compose up -d --wait datanode3
sleep 10
docker compose exec namenode hdfs fsck /data/events.csv -files -blocks -locations
diff -u artifacts/hadoop/result-with-combiner.txt \
  artifacts/hadoop/result-datanode-failure.txt
```

Фактические результаты:

- После остановки `datanode3` появился в секции `Dead datanodes`; все 17 блоков стали under-replicated.
- `hdfs dfs -cat /data/events.csv | wc -c` вернул **268 435 462**, то есть файл прочитался полностью.
- MapReduce с combiner успешно завершился: `Map output records=5 733 384`, `Reduce input records=80`, `MalformedRows=57`.
- После возврата узла исходный файл снова имеет 17 блоков с тремя живыми репликами, `Status: HEALTHY`;

![deadNode](docs/screenshots/read_with_dead_node.jpg)
![recoveredNode](docs/screenshots/recoverd_node.jpg)

## Часть 2. ClickHouse

Образ `clickhouse/clickhouse-server:24.8.14.39`. При первом запуске на пустом volume автоматически применяются файлы из `clickhouse/initdb/` в лексикографическом порядке.

### Схема и доступы

Таблица содержит `event_time DateTime`, `event_type LowCardinality(String)`, `user_id UInt64`, `country LowCardinality(String)` и `amount Decimal(12,2)`. Партиционирование по `toYYYYMM(event_time)` дает три партиции за три месяца, а начало ключа сортировки `event_type, event_time` соответствует аналитике по типам и часам.

```sql
ENGINE = MergeTree
PARTITION BY toYYYYMM(event_time)
ORDER BY (event_type, event_time, user_id);
```

`PARTITION BY` разделяет данные по месяцам.

`ORDER BY` определяет физический порядок данных внутри партиций и помогает запросам по типу и времени.

Для `analyst_ro` заданы:

- пароль `hw3-analyst-ro`, в SQL сохранен только его SHA-256-хеш;
- профиль `readonly=1`, `max_memory_usage=2147483648` (2 ГиБ), `max_execution_time=30`;
- квота `100` запросов за интервал `1 HOUR`;
- только `SELECT` на `default.events`.

### Наполнение данными

Всего **10 000 000 строк**, **100 000** различных пользователей, активные партиции `202609`, `202610`, `202611`.

### Аналитические запросы

Запросы находятся в `clickhouse/queries/` и выполняются от имени `analyst_ro`:

```bash
mkdir -p artifacts/clickhouse

docker compose exec -T clickhouse clickhouse-client \
  --user analyst_ro --password hw3-analyst-ro --format PrettyCompact \
  < clickhouse/queries/01_events_by_hour.sql \
  > artifacts/clickhouse/01-events-by-hour.txt

docker compose exec -T clickhouse clickhouse-client \
  --user analyst_ro --password hw3-analyst-ro --format PrettyCompact \
  < clickhouse/queries/02_top_purchases.sql \
  > artifacts/clickhouse/02-top-purchases.txt

docker compose exec -T clickhouse clickhouse-client \
  --user analyst_ro --password hw3-analyst-ro --format PrettyCompact \
  < clickhouse/queries/03_country_quantiles.sql \
  > artifacts/clickhouse/03-country-quantiles.txt
```

![events](docs/screenshots/event_by_hour.jpg)

![top](docs/screenshots/top_purchases.jpg)

![countries](docs/screenshots/countries.jpg)

## Часть 3. Redis

Redis `7.2.5-alpine` запускается с `redis/redis.conf` и именованным volume `redis-data`. Включены:

- `appendonly yes` и `appendfsync everysec` — AOF с синхронизацией на диск раз в секунду;
- `maxmemory 128mb`;
- `maxmemory-policy noeviction`;
- `protected-mode yes` и учебный пароль `hw3-redis`, поэтому клиенты из других контейнеров проходят аутентификацию.

Выбран `noeviction`, потому что вытеснение ключа rate limiter сбросило бы счетчик и позволило бы превысить лимит. При достижении лимита памяти Redis вернет ошибку записи вместо скрытого нарушения ограничения. Для учебной нагрузки восьми TTL-ключей 128 МиБ более чем достаточно. `everysec` является компромиссом между стоимостью синхронизации и возможной потерей небольшого хвоста операций при аварийном отключении.

### Rate limiter

Реализован fixed-window rate limiter в `redis/rate_limiter.py`. Ключ имеет вид `rate_limit:<run_id>:<window_id>:<user_id>`. Для каждой попытки выполняется `INCR`; на первом запросе окна дополнительно выполняется `EXPIRE ... NX`. Попытка разрешена, пока значение счетчика не превысило лимит. Каждый запуск использует новый `run_id`, поэтому повторные прогоны не влияют друг на друга.

Нагрузочный сервис `redis-load` собирается из фиксированного Python-образа с `redis-py 5.0.8` и запускается отдельным profile:

```bash
docker compose run --rm redis-load
```

Параметры по умолчанию: **5000 операций**, 32 потока, 8 пользователей, лимит 100 запросов на пользователя за 300 секунд. Их можно изменить через `TOTAL_REQUESTS`, `WORKERS`, `USER_COUNT`, `LIMIT` и `WINDOW_SECONDS`.

Фактический результат:

![rate_limiter](docs/screenshots/rate_limiter.jpg)

### TTL и AOF после restart

Сразу после нагрузки Redis был остановлен штатным restart и запущен повторно. Проверка показала:

![rate_limiter_2](docs/screenshots/rate_limiter_2.jpg)
![rate_limiter_3](docs/screenshots/rate_limiter_3.jpg)

- все восемь значений по-прежнему равны `625`;
- TTL сохранились и составляют примерно 279–280 секунд;
- `aof_enabled=1`, `aof_current_size=707111`, `aof_last_write_status=ok`;
- `maxmemory=134217728`, политика остается `noeviction`.

Команды для повторной проверки до истечения ключей:

```bash
docker compose restart redis
docker compose up -d --wait redis
docker compose exec redis redis-cli -a hw3-redis \
  --scan --pattern 'rate_limit:*'
docker compose exec redis redis-cli -a hw3-redis INFO persistence
```

## Остановка

```bash
docker compose stop
```
