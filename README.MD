# Highload HW3 — Hadoop/HDFS + ClickHouse + Redis

Рабочий стенд из трёх независимых частей в одном `docker-compose.yml`.
Всё поднимается одной командой:

```bash
docker compose up -d --build
```

`init` (HDFS) и `redis-load` отрабатывают один раз, `hadoop-client` остаётся живым
для интерактивных команд. Повторный запуск идемпотентен (данные не генерируются заново,
если файл уже есть; HDFS-директории и SQL-скрипты защищены `IF NOT EXISTS` / `-f`).

**Полный сброс состояния:** `docker compose down -v && rm -rf hadoop/data evidence/*`

| Сервис | Порт на хосте | Назначение |
|---|---|---|
| `namenode` | 9870 (Web UI), 19000 → 9000 (RPC) | HDFS NameNode |
| `datanode1..3` | — | 3 DataNode |
| `clickhouse` | 8123 (HTTP), 9000 (Native) | ClickHouse 24.8.14.39 |
| `redis` | 6379 | Redis 7.4.2 |

> Все `hdfs` / `hadoop` команды выполняются **внутри Compose-сети**
> (`docker compose exec hadoop-client ...`), потому что `dfs.client.use.datanode.hostname=true`
> и имена(DataNode) резолвятся через встроенный DNS Docker.

---

## Часть 1. Hadoop и MapReduce

### Конфигурация

* Образ: `apache/hadoop:3.4.1` (собранный `hadoop/Dockerfile` добавляет скомпилированные Java-классы и XML-конфиги).
* `dfs.replication = 3`, `dfs.blocksize = 16777216` (16 MiB).
* `mapreduce.framework.name = local` — настоящий MapReduce (сплиты по блокам HDFS, Mapper, Combiner, Reducer, счётчики), но без дополнительных JVM YARN, чтобы стек помещался в память ноутбука.
* Для эксперимента с отказом ускорены таймеры: `dfs.heartbeat.interval=1`, `dfs.namenode.heartbeat.recheck-interval=3000` (≈16 с до объявления DataNode мёртвым), `dfs.namenode.replication.interval=5`.

### Генерация данных (Java)

`hadoop/src/main/java/com/example/hadoop/GenerateEvents.java` генерирует CSV со схемой
`event_id,user_id,type,produced_at,amount` размером **205 MiB** (≈ 215 МБ),
 события распределены на 92 дня, веса типов неравномерные (`view` 50%, `click` 25%,
 `add_to_cart` 10%, `purchase` 8%, `refund` 7%), для `view`/`click` amount = 0,
 для остальных — логнормальное распределение. ~0.5% строк намеренно испорчены
 (лишнее поле, нечисловой/отрицательный `amount`, неизвестный тип, мусор).

`init` загружает файл в `/input/events.csv` и сохраняет отчёты в `evidence/hadoop/`.

### MapReduce-задача (Java)

`hadoop/src/main/java/com/example/hadoop/EventStats.java`:

* **Mapper**: разбирает строку, валидирует 5 полей и формат времени, суммирует
  `amount` в центах (`long`, без ошибок округления) и эмитит `(type, StatsWritable(count=1, cents))`.
  Любая битая строка игнорируется и увеличивает пользовательский счётчик
  `EventStats.MalformedRecords` (успешные — `EventStats.ValidRecords`).
* **Combiner**: отдельный `StatsCombiner` (типы ключа/значения те же, что у выхода Mapper:
  `Text -> StatsWritable`), локально схлопывает записи до 5 ключей на каждый Map-сплит.
  Использовать `StatsReducer` напрямую нельзя — его тип значения (`Text`) не совпадает
  с типом выхода Mapper (`StatsWritable`).
* **Reducer**: суммирует `count` и `cents` по типу события, пишет `count=..., amount=...`.

Запуск вручную:

```bash
docker compose exec hadoop-client /opt/hadoop-lab/scripts/run_mr.sh with-combiner true
docker compose exec hadoop-client /opt/hadoop-lab/scripts/run_mr.sh no-combiner false
```

### Сравнение счётчиков (Combiner vs без)

| Счётчик | С Combiner | Без Combiner |
|---|---:|---:|
| `EventStats.ValidRecords` | 4 165 951 | 4 165 951 |
| `EventStats.MalformedRecords` | 21 030 | 21 030 |
| `Map output records` | 4 165 951 | 4 165 951 |
| `Combine output records` | 65 | 0 |
| `Reduce input records` | 65 | 4 165 951 |
| `Reduce output records` | 5 | 5 |

**Объяснение.** Mapper создаёт по одной записи на каждую валидную строку, поэтому
`Map output records` одинаков в обоих запусках и равен числу валидных событий
(всего строк 4 186 981, из них 21 030 битых отброшены счётчиком `MalformedRecords`).
С Combiner для каждого из 13 Map-сплитов локально суммируются записи по 5 типам,
поэтому на вход Reducer попадает ровно `13 × 5 = 65` записей вместо 4 165 951 —
reduce input снижен в ~64 000 раз, объём shuffle и время agg-per-key падают на порядки.
`Reduce output records = 5` (по одному типу события) в обоих случаях, и итоговые
суммы совпадают до цента: `view 1 602 521 / 0.00`, `click 961 361 / 0.00`,
`add_to_cart 639 467 / 44 488 855.83`, `purchase 641 978 / 44 890 479.90`,
`refund 320 624 / 22 420 633.47`.

![HDFS fsck: блоки и реплики](screenshots/part1-01-fsck.png)

![MapReduce counters: с combiner и без](screenshots/part1-02-mr-counters.png)

### Эксперимент: отказ одного DataNode

**Гипотеза (записана до запуска эксперимента `tools/run_resilience_experiment.sh`).**
При остановке `datanode2` NameNode через ~16 с (3 × `dfs.heartbeat.interval` +
`dfs.namenode.heartbeat.recheck-interval=3000`) отметит узел мёртвым, в `hdfs fsck`
появятся `Under replicated blocks` (поскольку реплика каждого из 13 блоков лежала
и на `datanode2`, ожидаем все 13 блоков, `Average block replication = 2.0`,
`Missing replicas = 13`). При этом `Status: HEALTHY` сохранится: минимум
`dfs.namenode.min-replication=1` выполнен, `Missing blocks = 0`, а `dfs.replication=3` —
желаемое число реплик, а не требование для чтения. Поэтому `hdfs dfs -cat` и
MapReduce должны отработать без ошибок и выдать те же счётчики. После возврата
`datanode2` NameNode восстановит репликацию до 3, `Under replicated blocks` станет 0.

**Результат:** гипотеза подтвердилась. После `docker compose stop datanode2`:
`Live datanodes (2)`, `Under-replicated blocks: 13 (100.0 %)`,
`Average block replication: 2.0`, `Missing replicas: 13 (33.333332 %)`,
`Missing blocks: 0`, итог fsck `HEALTHY` (см. `evidence/hadoop/05-fsck-dn-down.txt`).
`hdfs dfs -cat /input/events.csv | head -3` вернул первые 3 строки CSV
(`06-read-dn-down.txt`), а MapReduce с combiner дал идентичные счётчики:
4 165 951 валидных / 21 030 битых / 65 записей на вход Reducer / 5 на выходе
(`07-mr-dn-down.txt`). После `docker compose start datanode2` репликация
восстановилась: `Live datanodes (3)`, `Under-replicated blocks: 0`,
`Average block replication: 3.0`, `Missing replicas: 0` (`08-fsck-recovered.txt`).

![Отказ DataNode и восстановление репликации](screenshots/part1-03-datanode-failure.png)

Воспроизведение: `tools/run_resilience_experiment.sh`.

---

## Часть 2. ClickHouse

* Образ с фиксированной версией: `clickhouse/clickhouse-server:24.8.14.39`,
  именованный volume `clickhouse-data` для `/var/lib/clickhouse`, порты `8123` и `9000`.
* SQL-скрипты смонтированы в `/docker-entrypoint-initdb.d` с префиксами `01_`, `02_`, `03_`
  (порядок применения детерминирован).
* `CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1` разрешает `CREATE USER/PROFILE/QUOTA` в init-скриптах.

### 01_schema.sql

`analytics.events` на `MergeTree`: `event_time DateTime`, `event_type LowCardinality(String)`,
`user_id UInt64`, `country LowCardinality(String)`, `amount Decimal(12,2)`.
`PARTITION BY toYYYYMM(event_time)` (3 партиции: июль, август, сентябрь),
`ORDER BY (event_type, toStartOfHour(event_time), user_id)` — оптимизирует
группировку по типу/часу и топ-пользователей внутри типа.

### 02_users.sql

* `analyst_ro`: пароль задан **sha256-хешем** (`IDENTIFIED WITH sha256_hash BY 'cb17...fb3'`,
  plaintext для стенда: `analyst_ro_2026`), профиль `readonly=1`,
  `max_memory_usage=2 000 000 000` (2 GB), `max_execution_time=30`,
  квота `FOR INTERVAL 1 HOUR MAX QUERIES 100`, `GRANT SELECT ON analytics.*`.
* У `default` непустой пароль `strong_default_pwd_2026` (передан через `CLICKHOUSE_PASSWORD`).

### 03_seed.sql

`INSERT ... SELECT ... FROM numbers(10000000)`: время равномерно на 92 дня
(2026-07-01 … 2026-09-30), `user_id` 1..100 000, 8 стран, типы через `multiIf(rand()%1000, ...)`
с неравномерными весами, `amount` = `exp(3.0 + 1.2 * randNormal(0,1))` (0 для `view`/`click`).
Проверено: **10 000 000** строк, **88.96 MiB** на диске, 12 активных партов
в 3 партициях (июль/август/сентябрь). `analyst_ro` видит все 10 млн строк через
`SELECT`, но `INSERT` отклоняется с `Code: 497 (ACCESS_DENIED)`
(`evidence/clickhouse/04-analyst-ro-*.txt`).

### Выполненные запросы

Файлы запросов: `clickhouse/queries/01..03_*.sql`, запуск: `tools/run_ch_queries.sh`.

1. Число событий по `event_type` и `toStartOfHour(event_time)` — **11 040 групп**
   (2 208 часов × 5 типов, 2026-07-01 … 2026-09-30); например, в час
   `2026-07-01 00:00:00`: `view 2521`, `click 1113`, `add_to_cart 475`,
   `purchase 389`, `refund 96` (`evidence/clickhouse/01_events_by_type_hour.txt`).
2. Топ-10 пользователей по сумме `amount` среди `purchase` — лидер `user_id=82901`
   с 112 покупками на **13 419.61**, затем `83924` (104 / 10 920.23),
   `65966` (113 / 8 419.07) … `20978` (106 / 7 792.89)
   (`evidence/clickhouse/02_top_users_purchase.txt`).
3. `quantiles(0.5, 0.9, 0.99)(amount)` по 8 странам (~1.25 млн событий каждая) —
   `q50 = 0` (75% событий `view`/`click` с нулевой суммой), `q90 ≈ 18–21`,
   `q99 ≈ 137–156` (например, `BR: [0, 21.05, 149.87]`). С фильтром `amount > 0`
   квантили выглядят как `BR: [19.27, 96.37, 329.93]`
   (`evidence/clickhouse/03_quantiles_by_country.txt`).

![ClickHouse: схема, пользователь и 10M строк](screenshots/part2-01-schema-seed.png)

![ClickHouse: события по типу и часу](screenshots/part2-02-type-hour.png)

![ClickHouse: топ-10 пользователей и квантили по странам](screenshots/part2-03-top-quantiles.png)

---

## Часть 3. Redis

* Образ `redis:7.4.2-alpine`, конфиг `redis/redis.conf`, именованный volume `redis-data:/data`.
* `appendonly yes`, `appendfsync everysec` — AOF для сохранения состояния между рестартами.

### Выбор политики вытеснения

`maxmemory 128mb`, **`maxmemory-policy allkeys-lru`**.
Сценарий — rate limiter: ключи `rl:u:<id>` создаются непрерывно и имеют TTL, но
общий объём ключей при большом числе пользователей не ограничен. Redis здесь
выступает bounded-хранилищем горячего состояния: при достижении лимита памяти
вытеснение Least-Recently-Used по **всем** ключам удерживает память и сохраняет
активные счётчики, к которым обращаются часто.
* `noeviction` привёл бы к ошибкам `OOM command not allowed` на `INCR` под нагрузкой;
* `volatile-lru` сработал бы только для ключей с TTL (у лидерборда/других данных TTL может не быть),
  а при переполнении тоже давал бы OOM;
* `allkeys-lfu` точнее для долгоживущих горячих ключей, но `allkeys-lru` проще и
  хорошо подходит для коротких окон rate limiter.

### Сценарий: rate limiter на `INCR` + `EXPIRE`

`redis/src/main/java/com/example/redis/LoadTest.java` — чистый Java RESP-клиент без
внешних зависимостей, многопоточная нагрузка (8 потоков × 3000 запросов = **24 000**):
для пользователя `u` выполняется `INCR rl:u:u`; если счётчик стал `1`, выставляется
`EXPIRE rl:u:u 20`; запрос разрешён при счётчике `<= 100`, иначе заблокирован.
(В продакшене `INCR`+`EXPIRE` оборачивают в Lua-скрипт для полной атомарности
при падении между командами; здесь намеренно использован базовый паттерн из задания.)

Результат под нагрузкой: **24 000** запросов за **171 ms** (~140 351 req/s),
`ALLOWED = 2 000` (ровно 20 пользователей × лимит 100), `BLOCKED = 22 000`,
`errors = 0`, задержка `p50 / p95 / p99 = 0.04 / 0.11 / 0.19 ms`.
Проверка сразу после нагрузки: `DBSIZE = 20`, для ключей `rl:u:0..19`
`GET` ≈ 1150–1220 и `TTL` ≈ 18–20 s (окно истекает), `evicted_keys = 0`,
`used_memory = 1.15M` при `maxmemory = 128M`, `aof_enabled = 1`,
`aof_last_write_status = ok` (`evidence/transcripts/p3-02.txt`, `p3-03.txt`).

![Redis: конфигурация AOF и maxmemory](screenshots/part3-01-config.png)

![Redis: нагрузка 24 000 операций INCR + EXPIRE](screenshots/part3-02-load.png)

![Redis: проверка ключей, TTL и статистики](screenshots/part3-03-verify.png)

---

## Скринкаст (DoR DevOps/ФиБ)

[`screencast.mp4`](screencast.mp4) — ≤ 1 минуты, все три части, собран из реальных
скриншотов выполненных команд.

## GitHub и PR

Локальный git-репозиторий создан с историей `main` → ветка `feature/stack` → merge (PR-style).
Для публикации на GitHub:

```bash
git remote add origin git@github.com:<user>/<repo>.git
git push -u origin main
gh pr create --title "Hadoop + ClickHouse + Redis lab" --body "See README.MD"
```
