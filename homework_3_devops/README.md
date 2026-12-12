# HW3 — Hadoop, ClickHouse, Redis (трек DevOps)

Домашняя работа №3 курса «Разработка высоконагруженных систем» (ИТМО, осень 2026).
Дедлайн: 2026-12-12 23:59 UTC+3.

Три независимые части, каждая — свой класс систем:

| Часть | Система | Что показывает работа |
|---|---|---|
| 1 | HDFS + MapReduce | блочное хранение с репликацией, batch-вычисления, отказоустойчивость |
| 2 | ClickHouse | колоночная аналитика на больших объёмах, роли и лимиты |
| 3 | Redis | in-memory структуры данных, персистентность и политика вытеснения |

Всё поднимается одним `docker-compose.yml`; части можно запускать по отдельности
профилями и явным перечислением сервисов.

**Скринкаст по трём частям** (≈1.5 мин, ~20 секунд на часть):
[screencast.mp4](screencast.mp4)

## Структура

```
homework_3_devops/
├── docker-compose.yml          # HDFS + ClickHouse + Redis + одноразовые init-сервисы
├── part1-hdfs/
│   ├── Dockerfile              # apache/hadoop + python3 (только если его нет в образе)
│   ├── conf/                   # core-site.xml, hdfs-site.xml
│   ├── scripts/                # генератор CSV, загрузка в HDFS, fsck, запуск job
│   ├── mr/                     # mapper.py + agg.py (combiner и reducer — один скрипт)
│   └── screenshots/            # скриншоты и текстовые выгрузки прогонов
├── part2-clickhouse/
│   ├── initdb/                 # 01_schema.sql, 02_users.sql, 03_seed.sql
│   ├── scripts/queries.sql     # три запроса задания
│   └── screenshots/
└── part3-redis/
    ├── conf/redis.conf         # AOF + maxmemory + allkeys-lfu
    ├── scripts/load.py         # rate limiter на Lua + нагрузка (stdlib, без зависимостей)
    └── screenshots/

screencast.mp4                  # ролик по трём частям
```

## Запуск

Минимально нужна машина с 6–8 ГБ под Docker: четыре JVM Hadoop занимают ~4 ГБ,
поэтому части удобнее поднимать по очереди (на 8+ ГБ можно `docker compose up -d` целиком).

```bash
# часть 1: HDFS + данные + MapReduce
docker compose build                                  # hw3/hadoop:3.3.6
docker compose up -d namenode datanode1 datanode2 datanode3 datagen uploader
docker compose exec namenode hdfs fsck /data/events.csv -files -blocks -locations
docker compose --profile mr run --rm mr                              # без combiner
docker compose --profile mr run --rm -e WITH_COMBINER=1 mr           # с combiner

# часть 2: ClickHouse
docker compose stop namenode datanode1 datanode2 datanode3
docker compose up -d clickhouse

# часть 3: Redis
docker compose stop clickhouse
docker compose up -d redis
docker compose --profile tools run --rm redis-load
```

Данные не теряются между запусками: всё состояние в named volume'ах
(`docker compose down` их сохраняет; удаляет только `down -v`).

---

## Часть 1. HDFS + MapReduce

Кластер: 1 NameNode + 3 DataNode, `dfs.replication=3`, `dfs.blocksize=16 МиБ`,
конфиг — `part1-hdfs/conf/*.xml`, монтируется в каждый контейнер по файлу
(монтирование каталога целиком стёрло бы `log4j2.properties` из образа).

Данные: CSV `event_id,user_id,type,produced_at,amount`, 210 МБ, 4 892 838 строк,
из них 9 697 битых (0.2 %) — генерируются детерминированно (`--seed 42`) и загружаются
init-сервисами, без ручных шагов.

**Блоки и реплики** (`part1-hdfs/screenshots/PART_1fsck.txt`):

```
/data/events.csv 220200966 bytes, replicated: replication=3, 14 block(s):  OK
 Total blocks (validated): 14 (avg. block size 15728640 B)
 Minimally replicated blocks: 14 (100.0 %)
 Under-replicated blocks:    0 (0.0 %)
 Average block replication:  3.0
 Number of data-nodes:       3
```

210 МиБ при блоке 16 МиБ → 14 блоков (13 полных + последний 2 МиБ), 42 блока-реплики.
Файл занимает 3×220 МБ на дисках — размер блока это верхняя граница, а не предвыделение.

![fsck: блоки и реплики](part1-hdfs/screenshots/PART_1_image_1.png)
![fsck: сводка](part1-hdfs/screenshots/PART_1_image_2.png)

**MapReduce** — Hadoop Streaming, `mr/mapper.py` парсит строку и отдаёт
`тип → (1, копейки)`, `mr/agg.py` суммирует. Один скрипт работает и combiner'ом,
и reducer'ом, потому что `(count, sum)` ассоциативны и коммутативны.

Результат (оба прогона совпали, это и есть проверка корректности combiner'а):

| тип | count | сумма |
|---|---|---|
| add_to_cart | 488 138 | 0.00 |
| click | 1 220 330 | 0.00 |
| login | 49 038 | 0.00 |
| purchase | 342 116 | 15 359 486.22 |
| refund | 97 614 | 4 393 151.16 |
| view | 2 685 905 | 0.00 |

Битые строки в Counter: 9 697 = `Map input records − Map output records`,
печатается на каждую map-задачу в группе `etl:bad_lines`.

**Отказ DataNode** (`part1-hdfs/screenshots/PART_1_underreplicated.png`,
`PART_1_replica_recovered.png`): после `docker compose stop datanode3` NameNode
объявляет узел мёртвым через `2×30с + 30с = 90с` (в конфиге
`dfs.namenode.heartbeat.recheck-interval=30s` вместо стандартных 300 с), после чего
все 14 блоков уходят в `Under-replicated`, средняя репликация падает до 2.0,
чтение файла продолжает работать. После `start datanode3` счётчик возвращается в 0.

![under-replicated](part1-hdfs/screenshots/PART_1_underreplicated.png)
![реплика восстановлена](part1-hdfs/screenshots/PART_1_replica_recovered.png)

### Эксперимент: combiner

![счётчики обоих прогонов](part1-hdfs/screenshots/PART_1Combiner_summary.png)

| Счётчик | без combiner | с combiner |
|---|---|---|
| Map input records | 4 892 838 | 4 892 838 |
| **Map output records** | **4 883 141** | **4 883 141** |
| Combine input records | 0 | 4 883 141 |
| Combine output records | 0 | 84 |
| **Reduce input records** | **4 883 141** | **84** |
| **Reduce shuffle bytes** | **61 274 398** | **1 743** |

**Гипотеза:** combiner не изменит `Map output records` (это счётчик вывода map-функции,
combiner работает уже внутри сортировки/спилла), но резко уменьшит то, что пересекает
сеть, то есть `Reduce input records` и `Reduce shuffle bytes`.

**Результат:** подтвердилась. По сети ушло в **35 000 раз** меньше байт
(61 274 398 → 1 743), reducer прочитал 84 записи вместо 4.88 млн.
`84 = 14 map-задач × 6 типов событий`: каждая map-задача свернула свой кусок до шести
пар, reducer только сложил их. `Map output records` остался 4 883 141, как и предсказано.

**Вывод:** combiner — самый дешёвый рычаг против shuffle, и он не меняет логику map,
только объём передачи. Цена — требование ассоциативности: для среднего чека такой
combiner был бы неверен (среднее из средних ≠ среднее), понадобился бы формат `(sum, count)`.

---

## Часть 2. ClickHouse

Образ `clickhouse/clickhouse-server:24.8` (фиксированная версия), named volume на
`/var/lib/clickhouse`, порты 8123 и 9000, SQL в `/docker-entrypoint-initdb.d`
с порядком по префиксам `01_` → `02_` → `03_`.

Схема: `MergeTree`, `PARTITION BY toYYYYMM(event_time)`, `ORDER BY (event_type, event_time)`,
`LowCardinality(String)` для типа и страны, `Decimal(12,2)` для суммы.

10 000 000 строк, 3 месяца (сентябрь–ноябрь 2026), `user_id` 1..100 000, неравномерные
веса типов через `rand()`, `amount` логнормальный `exp(3.4 + 0.9·randNormal(0,1))`,
у view/click/add_to_cart/login — 0.

Пользователь `analyst_ro`: `sha256_password`, `readonly=1`, `max_memory_usage=2GB`,
`max_execution_time=30`, квота 100 запросов в час; у `default` пароль не пустой.

![три запроса и проверка ролей](part2-clickhouse/screenshots/PART_2_clickhouse_data_1.png)
![данные и права](part2-clickhouse/screenshots/PART_2_clickhouse_data_2.png)

Проверка: `SELECT count() FROM analytics.events` → `10000000`;
`SELECT name, auth_type FROM system.users` → `default plaintext_password`,
`analyst_ro sha256_password`; `INSERT` под `analyst_ro` падает с
`Cannot execute query in readonly mode`.

---

## Часть 3. Redis

`part3-redis/conf/redis.conf`: `appendonly yes`, `appendfsync everysec`,
`maxmemory 256mb`, `maxmemory-policy allkeys-lfu` (обоснование — в комментариях конфига
и в таблице решений ниже).

Сценарий — rate limiter: `INCR` + `EXPIRE` одним Lua-скриптом, лимит 10 запросов
в минуту на пользователя. Нагрузка: 50 пользователей × 100 запросов,
клиент Redis реализован на stdlib (RESP), поэтому в контейнер не нужны зависимости.

Результат прогона: 5 000 операций, разрешено 500, заблокировано 4 500
(ровно 50 пользователей × лимит 10), TTL ключа после прогона — около 60 секунд,
`aof_enabled:1`, `aof_last_write_status:ok`, `maxmemory_policy:allkeys-lfu`.

![запуск Redis и конфиг](part3-redis/screenshots/PART_3_redis_start.png)
![сценарий rate limiter вручную](part3-redis/screenshots/PART_3_ratelimit_redis.png)
![INFO memory и persistence](part3-redis/screenshots/PART_3_persistent_and_memory.png)

---

## Решения (почему именно так)

| Решение | Выбрано | Почему |
|---|---|---|
| MapReduce: YARN или local | local (LocalJobRunner) | задание требует HDFS-кластер (1 NN + 3 DN) и не требует YARN; local-режим убирает ещё три демона и ~1.5 ГБ памяти, а счётчики и combiner работают штатно. Теряем распределённое исполнение и data locality — осознанно |
| Конфиг HDFS: xml или env | xml-файлы | конфиг читается в git, ключи совпадают с документацией Hadoop, не зависит от env-магии конкретного образа. Цена — 2 строки монтирования на сервис |
| `dfs.blocksize` | 16 МиБ | 210 МиБ → 14 блоков и 14 map-задач: fsck нагляднее, чем при 32 МиБ (7 блоков), а накладные расходы при таком объёме несущественны |
| Как гарантировать 3 реплики | ждать регистрации DN до загрузки | `wait_for_hdfs.sh` ждёт `Live datanodes (3)` по `dfsadmin -report`; иначе первые блоки успевают записаться в 2 копии и потом догоняются |
| Таймаут детекта DN | `recheck-interval=30s` | стандартные 630 с делают эксперимент с отказом невыносимым; 90 с достаточно, чтобы увидеть переход в under-replicated |
| `PARTITION BY` | `toYYYYMM(event_time)` | 3 месяца → 3 партиции: отсечение по времени и дешёвое удаление месяца через `DROP PARTITION`. Партиционирование по дню дало бы 90 партиций и merge pressure |
| `ORDER BY` | `(event_type, event_time)` | все три запроса фильтруют по типу: префикс первичного ключа работает как отсечение, внутри типа — диапазон по времени и лучшее сжатие |
| `maxmemory-policy` | `allkeys-lfu` | `allkeys` — потому что ключ без TTL при `volatile-*` не вытеснится никогда; `lfu` — потому что всплеск запросов от одного пользователя при LRU вытесняет счётчики постоянных |
| Сценарий Redis | rate limiter на Lua | одна атомарная операция вместо двух команд: падение между `INCR` и `EXPIRE` не оставит «вечный» счётчик |

## Ограничения работы

- YARN не поднимается (осознанно, см. таблицу решений) — MapReduce исполняется в
  LocalJobRunner внутри контейнера-клиента, данные при этом читаются из HDFS.
- Все контейнеры работают от root: named volume создаётся root'ом, иначе NameNode не
  сможет писать в `/hadoop/dfs/name`. В продакшене — entrypoint с `chown` и сбросом прав.
- Пароли ClickHouse (`hw3_default_2026`, `analyst_ro_2026`) лежат в репозитории: это
  учебный стенд, поднимаемый локально; секретов продакшена здесь нет.
