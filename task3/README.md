# ДЗ №3: Hadoop MapReduce, ClickHouse, Redis

Три независимые части, каждая поднимается своим `docker compose up` из своей папки.
Код — Java + SQL + shell; jar'ы собираются в контейнерах (на хосте ничего ставить не нужно).

```
task3/
├── part1-hadoop/      # HDFS (1 NameNode + 3 DataNode) + YARN + MapReduce-задача
├── part2-clickhouse/  # ClickHouse 24.8: init-SQL, 10M строк, 3 запроса
├── part3-redis/       # Redis 7.4: AOF, maxmemory-policy, rate limiter под нагрузкой
└── docs/              # сохранённые выводы всех проверок (основа для скриншотов)
```

**Требования:** Docker Desktop (Linux containers), ~12 GB RAM, ~10 GB диска.
Порт 9000 занимает ClickHouse, поэтому HDFS NameNode проброшен на хост как `9100`
(внутри compose-сети он по-прежнему `namenode:9000`) — части можно поднимать одновременно.

---

# Часть 1. Hadoop и MapReduce

## 1.1. Схема стенда

```
                      ┌──────────────┐
   :9870 (UI) ───────▶│  namenode    │◀── hdfs://namenode:9000
                      └──────┬───────┘
              ┌──────────────┼──────────────┐
        ┌─────▼─────┐  ┌─────▼─────┐  ┌─────▼─────┐
        │datanode1  │  │datanode2  │  │datanode3  │   dfs.replication=3
        └───────────┘  └───────────┘  └───────────┘   dfs.blocksize=32 MB

   :8088 (UI)  ── resourcemanager + nodemanager (YARN)
   :19888 (UI) ── jobhistory
```

- `mr-job/conf/*.xml` — единые конфиги кластера; монтируются во все контейнеры
  и копируются в `$HADOOP_HOME/etc/hadoop` на старте.
- **Init-сервисы** (одноразовые, `restart: "no"`, ручных шагов нет):
  - `datagen` — генерирует `events.csv` (5 000 000 строк, ~253 МБ) в общий volume;
  - `mr-build` — собирает `events-mr-job.jar` Maven'ом **в контейнере**;
  - `hdfs-init` — ждёт NameNode + 3 DataNode, создаёт каталоги и загружает CSV в HDFS.

### Запуск

```bash
cd task3/part1-hadoop
docker compose up -d                    # весь кластер + init-сервисы
docker compose logs -f hdfs-init        # ждём HDFS_INIT_DONE
```

NameNode форматируется только при первом старте (проверка `current/VERSION`),
данные хранятся в named volumes и переживают `docker compose down`.

### Данные

CSV `event_id,user_id,type,produced_at,amount` — 5 000 000 строк (~253 МБ):
- типы: view 45%, click 20%, add_to_cart 15%, purchase 15%, refund 5%;
- amount логнормальный (медиана ~100, p99 ~616), у view/click = 0;
- ~0.1% строк битые (неверное число полей / нечисловой amount / пустой тип).

## 1.2. fsck: блоки и реплики

```bash
docker exec hadoop-namenode hdfs fsck /data/events/events.csv -files -blocks -locations
```

Файл **265 193 745 байт** разбит на **8 блоков** по 32 МБ (последний ~30 МБ),
у каждого `Live_repl=3` — три реплики на трёх разных DataNode:

```
/data/events/events.csv 265193745 bytes, replicated: replication=3, 8 block(s):  OK
0. blk_1073741862_1038 len=33554432 Live_repl=3  [datanode1, datanode2, datanode3]
...
Status: HEALTHY
 Number of data-nodes:  3
 Total blocks (validated): 8 (avg. block size 33149218 B)
 Minimally replicated blocks: 8 (100.0 %)
 Default replication factor: 3
 Average block replication: 3.0
 Missing blocks: 0, Corrupt blocks: 0
```

Полный вывод: `docs/fsck_healthy.txt`.

> 【СКРИНШОТ 1】 Вывод fsck: 8 блоков, у каждого `Live_repl=3` с тремя DataNode.

## 1.3. MapReduce-задача

`mr-job/src/main/java/ru/hse/hw/events/`:
- `EventTypeAmountJob.EventsMapper` — парсит CSV; битые строки →
  `context.getCounter(BAD_RECORDS).increment(1)`, валидные → `(type, SumWritable{1, amount})`;
- `SumCombiner` — combiner: локально суммирует `(count, amountСents)`
  (выходные типы **совпадают с map-выходом**, иначе Hadoop падает с `wrong value class`);
- `EventTypeAmountJob.SumReducer` — финальная агрегация, вывод `type \t count \t total_amount`;
- `SumWritable` — собственный `Writable` (long count + long amountCents;
  суммы в копейках — без ошибок округления float).

Запуск (combiner управляется флагом `-Djob.enable.combiner`):

```bash
docker exec hadoop-namenode bash /scripts/run_mr_job.sh with      # с combiner
docker exec hadoop-namenode bash /scripts/run_mr_job.sh without   # без combiner
```

### Счётчики: с combiner и без

| Счётчик | Без combiner | С combiner |
|---|---|---|
| Map input records | 5 000 001 | 5 000 001 |
| Map output records | 4 994 985 | 4 994 985 |
| Combine input records | 0 | 4 994 985 |
| Combine output records | 0 | **40** |
| Reduce input records | **4 994 985** | **40** |
| BAD_RECORDS | 5 015 | 5 015 |
| GOOD_RECORDS | 4 994 985 | 4 994 985 |

**Почему так.** Combiner — «локальный reducer», работающий на стороне маппера
до shuffle. Без него каждая из 4 994 985 пар `(type, value)` идёт по сети в reducer.
С combiner'ом маппер суммирует одинаковые ключи ещё до отправки: у нас 16 map-задач
и 5 типов событий → `Combine output records = 40` пар вместо 4 994 985. Поэтому
`Reduce input records` падает с 4 994 985 до **40** — на несколько порядков меньше
shuffle-трафика и работы reducer'а.

`Map output records` при этом одинаковый: combiner запускается *после* счётчика
map output — счётчик фиксирует, сколько записей маппер отдал коллектору.

Результат задачи (одинаков в обоих прогонах):

```
purchase     623926  107168253.73
view        1874186           0.00
add_to_cart  623848  107324127.65
click       1665010           0.00
refund       208015   35404263.58
```

Полные логи: `docs/run_with_combiner_full.log`, `docs/run_without_combiner_full.log`.

> 【СКРИНШОТ 2】 Блок счётчиков обеих задач (Map output / Combine output / Reduce input).

## 1.4. Эксперимент с отказом DataNode

### Гипотеза (записана ДО эксперимента)

> Останавливаем `datanode3`:
> 1. через ~30-60 сек NameNode пометит узел dead (heartbeat recheck ускорен до 5 сек)
>    и все 8 блоков станут **under-replicated** (2 реплики из 3):
>    fsck покажет `Under-replicated blocks: 8 (100%)`, `Average block replication: 2.0`;
> 2. **чтение продолжит работать** — клиент возьмёт любую из живых реплик,
>    `hdfs dfs -cat` вернёт все 5 000 001 строк;
> 3. **MapReduce-задача выполнится успешно** — данные не потеряны, 2 копии из 3 доступны;
> 4. после возврата `datanode3` NameNode автоматически перереплицирует блоки,
>    fsck снова `HEALTHY`, у всех блоков `Live_repl=3`.

### Результаты

`bash scripts/dn_experiment.sh stop` (запускается **на хосте** из `part1-hadoop`:
скрипт останавливает DN3 через `docker compose stop`, ждёт 75 сек, снимает fsck,
читает файл, запускает MR-задачу):

```
Live datanodes (2):
Dead datanodes (1):
Under-replicated blocks:  8 (100.0 %)      ← гипотеза п.1 подтверждена
Average block replication: 2.0

READ TEST: 5000001 строк прочитано за 2.7 сек    ← п.2 подтверждён
MR JOB: completed successfully, Reduce input records=40, BAD_RECORDS=5015  ← п.3
```

После `dn_experiment.sh start` (DN3 возвращается):

```
Under-replicated blocks: 0 (0.0 %)   Status: HEALTHY
все 8 блоков: Live_repl=3            ← п.4 подтверждён
```

Логи: `docs/dn_experiment_stop.txt`, `docs/dn_experiment_start.txt`,
`docs/fsck_dn_down.txt`.

> 【СКРИНШОТ 3】 `fsck` с `Under-replicated blocks: 8 (100.0 %)` и `Live_repl=2`.
> 【СКРИНШОТ 4】 `fsck` после возврата DN: `HEALTHY`, `Live_repl=3`.

---

# Часть 2. ClickHouse

## 2.1. Конфигурация

`part2-clickhouse/docker-compose.yaml`:
- образ **`clickhouse/clickhouse-server:24.8.14.39`** (фиксированная LTS-версия);
- named volume `clickhouse_data:/var/lib/clickhouse`;
- порты `8123` (HTTP) и `9000` (native TCP);
- SQL-файлы монтируются в `/docker-entrypoint-initdb.d` с префиксами
  **`01_`, `02_`, `03_`, `04_`** — порядок применения явный и детерминированный.

```bash
cd task3/part2-clickhouse
docker compose up -d
# init-скрипты и seed 10M строк идут при первом старте (~2-3 мин)
docker logs -f clickhouse-server
```

## 2.2. Схема (`01_schema.sql`)

```sql
CREATE DATABASE IF NOT EXISTS hw;
CREATE TABLE hw.events
(
    event_time  DateTime,
    event_type  LowCardinality(String),
    user_id     UInt64,
    country     LowCardinality(String),
    amount      Decimal(12, 2)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(event_time)
ORDER BY (event_type, event_time, user_id);
```

- `PARTITION BY toYYYYMM(event_time)` — 3 месяца = 3 партиции; запросы с фильтром
  по времени отсекают целые партиции (partition pruning), старые данные можно
  удалять через `DROP PARTITION` без перезаписи.
- `ORDER BY (event_type, event_time, user_id)` — основные запросы фильтруют по
  типу события и времени (разбивка по часам), поэтому `event_type` первым в ключе;
  `event_time` вторым — для диапазонов по времени; `user_id` — для агрегаций
  по пользователю (топ-10 покупателей).
- `LowCardinality(String)` на `event_type` (5 значений) и `country` (5 значений) —
  словарное кодирование: меньше памяти и быстрее GROUP BY.

## 2.3. Пользователь `analyst_ro` (`02_users.sql`)

```sql
CREATE USER IF NOT EXISTS analyst_ro
    IDENTIFIED WITH sha256_password BY 'analyst_ro_Pass!2026'
    DEFAULT DATABASE hw;
GRANT SELECT ON hw.* TO analyst_ro;

CREATE SETTINGS PROFILE IF NOT EXISTS analyst_profile
    SETTINGS readonly = 1, max_memory_usage = 2147483648, max_execution_time = 30
    TO analyst_ro;

CREATE QUOTA IF NOT EXISTS analyst_quota
    FOR INTERVAL 1 HOUR MAX QUERIES 100
    TO analyst_ro;
```

Проверка (фактические результаты):

```
analyst_ro: SELECT count() FROM hw.events  →  10000000   (работает)
analyst_ro: INSERT ...  →  ACCESS_DENIED (Not enough privileges / readonly)
system.users: analyst_ro auth_type = sha256_password   (пароль хранится как sha256-хеш)
system.settings_profile_elements:
    readonly          1
    max_memory_usage  2147483648
    max_execution_time 30
system.quotas: analyst_quota → apply_to_list=['analyst_ro'], durations=[3600]
```

**Пароль `default` непустой.** `default` определён в `users.xml` (readonly-хранилище),
поэтому `ALTER USER default` невозможен. Пароль задан sha256-хешем
`sha256('D3fau1t_N0tEmpty!2026') = 7efbfbee...d904` в
`users.d/default-user.xml`; проверка: соединение без пароля и с неверным паролем
даёт `AUTHENTICATION_FAILED`, с верным — работает.

## 2.4. Наполнение (`03_seed.sql`)

10 000 000 строк через `INSERT ... SELECT ... FROM numbers(10000000)`:
- `event_time`: 2026-09-01 … 2026-11-30 (**3 месяца**);
- `user_id`: **1..100 000** (100 000 уникальных);
- `event_type`: неравномерные веса 45/20/15/15/5 % (`multiIf` по `rand(1)`);
- `country`: RU/KZ/BY/DE/US = 35/25/20/13/7 %;
- `amount`: **логнормальное** `100·exp(0.8·z)`, `z=randNormal(0,1)`;
  у view/click — 0.

Фактическая проверка (свежий volume, seed отработал автоматически):

```
total=10000000  min=2026-09-01  max=2026-11-29  users=100000
view 4500256 (45.00%)  click 2000754 (20.01%)  add_to_cart 1500286 (15.00%)
purchase 1498813 (14.99%)  refund 499891 (5.00%)
медиана amount: 99-102, p99: 615-662
```

## 2.5. Запросы и результаты

### Q1. Число событий по `event_type` и `toStartOfHour(event_time)`

```sql
SELECT toStartOfHour(event_time) AS hour, event_type, count() AS cnt
FROM hw.events
GROUP BY hour, event_type
ORDER BY hour DESC, event_type
LIMIT 15;
```

```
2026-11-29 23:00  add_to_cart   686
2026-11-29 23:00  click         968
2026-11-29 23:00  purchase      699
2026-11-29 23:00  refund        202
2026-11-29 23:00  view         2078
2026-11-29 22:00  add_to_cart   722
...
```

### Q2. Топ-10 пользователей по сумме amount среди purchase

```sql
SELECT user_id, sum(amount) AS total_amount, count() AS purchases
FROM hw.events
WHERE event_type = 'purchase'
GROUP BY user_id
ORDER BY total_amount DESC
LIMIT 10;
```

```
user_id  total_amount  purchases
87771         6830.00         27
32927         6562.00         20
32588         6538.00         28
3648          6401.00         14
65429         6399.00         21
89902         6370.00         23
57924         6282.00         19
41576         6164.00         21
13709         6083.00         19
85830         5921.00         19
```

### Q3. `quantiles(0.5, 0.9, 0.99)(amount)` по странам

```sql
SELECT country, quantiles(0.5, 0.9, 0.99)(amount) AS amount_quantiles
FROM hw.events
GROUP BY country
ORDER BY country;
```

```
BY  [0, 155, 440]
DE  [0, 157.9, 451.36]
KZ  [0, 155, 465]
RU  [0, 161, 447.27]
US  [0, 150, 458.09]
```

Полные выводы: `docs/clickhouse_q1.txt`, `docs/clickhouse_q2.txt`, `docs/clickhouse_q3.txt`.

> 【СКРИНШОТ 5】 Результат Q1 (события по типу и часу).
> 【СКРИНШОТ 6】 Результат Q2 (топ-10 покупателей).
> 【СКРИНШОТ 7】 Результат Q3 (квантили по странам).

---

# Часть 3. Redis

## 3.1. Конфигурация

`part3-redis/redis/redis.conf`:
- **`appendonly yes`**, `appendfsync everysec` — AOF включён; fsync раз в секунду:
  максимум теряем ~1 секунду записей при аварийном падении, при этом скорость
  записи остаётся высокой (fsync не блокирует каждую команду);
- **`maxmemory 256mb`**, **`maxmemory-policy allkeys-lru`**.

**Обоснование политики.** Сценарий — rate limiter на `INCR+EXPIRE`:
ключи `ratelimit:<user>:<окно>` живут не дольше TTL окна (65 сек).
При заполнении памяти:
- `noeviction` — Redis начал бы отклонять записи (`OOM command not allowed`),
  и лимитер перестал бы работать;
- `volatile-lru` — вытеснял бы только ключи с TTL; подошло бы, но у нас все
  ключи с TTL, а при отсутствии кандидатов всё равно вернулся бы к OOM;
- **`allkeys-lru`** — вытесняет наименее недавно использованные ключи среди всех.
  Для лимитера это безопасно: старые окна всё равно истекают, а «горячие»
  счётчики активных пользователей имеют свежий доступ и LRU их не трогает.
  Redis при этом продолжает принимать записи. Выбран как самый устойчивый
  к всплескам вариант.

```bash
cd task3/part3-redis
docker compose up -d
```

## 3.2. Сценарий: rate limiter на INCR + EXPIRE

`src/main/java/ru/hse/hw/ratelimit/RateLimitLoad.java` (Jedis, 8 потоков):
- ключ `ratelimit:<user>:<window_start>` — fixed window 60 сек;
- `INCR key`; если результат `1` — `EXPIRE key 65` (TTL чуть больше окна);
- `count <= limit` → запрос пропущен, иначе отклонён (аналог HTTP 429);
- 200 пользователей, из них 5 «тяжёлых» генерируют 10% трафика (всплески);
- замеры: allowed/rejected/errors, throughput, avg/max latency.

Сборка и запуск (jar собирается в контейнере Maven):

```bash
docker run --rm -v "$PWD:/src" -v ratelimit_m2:/root/.m2 -w //work \
  maven:3.9-eclipse-temurin-17 bash -c \
  "cp -r /src/src /src/pom.xml . && mvn -q package -DskipTests"
java -jar target/ratelimit-load.jar localhost 6379 8 5000 100 60
```

### Прогон 1 — лимит 100 req/60s на пользователя (40 000 операций)

```
total_ops        : 40000
allowed          : 20000 (50,0%)
rejected         : 20000 (50,0%)
errors           : 0
elapsed_ms       : 4258
throughput_rps   : 9394
latency_avg_us   : 844
latency_max_us   : 100256
```

Ровно 50/50 — корректно: 200 пользователей × 100 разрешённых = 20 000, остальные
20 000 отклонены. Время прогона 9 сек — все в одном окне.

### Прогон 2 — жёсткий лимит 20 req/60s (50 000 операций)

```
total_ops        : 50000
allowed          : 4000 (8,0%)
rejected         : 46000 (92,0%)
errors           : 0
elapsed_ms       : 6205
throughput_rps   : 8058
latency_avg_us   : 984
latency_max_us   : 87084
```

4000 пропущенных = ровно 200 пользователей × 20 запросов за одно окно;
92% запросов отклонены — ограничитель реально режет трафик.

### Персистентность AOF

```
до перезапуска:  SET ratelimit:persist-test 42 EX 300  →  42
docker restart redis-server
после:           GET ratelimit:persist-test             →  42   ← данные восстановлены из AOF
aof_enabled:1, aof_last_write_status:ok, loading:0
BGREWRITEAOF:    AOF сжат 4 039 180 → 15 675 байт
```

(При первом прогоне проверяли так же настоящий счётчик лимитера:
`ratelimit:1:<window> = 336` до и после `docker restart`.)

Логи: `docs/load_run1_limit100.txt`, `docs/load_run2_limit20.txt`.

> 【СКРИНШОТ 8】 INFO persistence/memory: `aof_enabled:1`, `maxmemory 256mb`, `allkeys-lru`.
> 【СКРИНШОТ 9】 Итоги прогона 40 000 ops: allowed/rejected/throughput.
> 【СКРИНШОТ 10】 После нагрузки: AOF + ключ выжил рестарт Redis (`336` до и после).

---

## Приложение: как воспроизвести

**Сценарий скринкаста** (что показывать, что говорить, тайминг ~20 сек на часть):
[`docs/SCREENCAST.md`](docs/SCREENCAST.md).

```bash
# Часть 1
cd task3/part1-hadoop && docker compose up -d
docker compose logs -f hdfs-init                     # дождаться HDFS_INIT_DONE
docker exec hadoop-namenode hdfs fsck /data/events/events.csv -files -blocks -locations
docker exec hadoop-namenode bash /scripts/run_mr_job.sh with
docker exec hadoop-namenode bash /scripts/run_mr_job.sh without
bash scripts/dn_experiment.sh stop                   # эксперимент с DN (на хосте)
bash scripts/dn_experiment.sh start

# Часть 2
cd task3/part2-clickhouse && docker compose up -d
docker logs -f clickhouse-server                     # дождаться завершения seed
bash scripts/run_queries.sh                          # три запроса -> task3/docs/

# Часть 3
cd task3/part3-redis && docker compose up -d
bash scripts/run_load.sh                             # сборка jar + оба прогона нагрузки
```
