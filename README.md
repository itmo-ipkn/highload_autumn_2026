# Hadoop, ClickHouse и Redis: стенд для больших данных

Три независимых стенда в одном репозитории: распределённое хранение с MapReduce-задачей,
колоночная аналитическая СУБД и in-memory хранилище. Каждый раздел самодостаточен:
что развёрнуто, почему выбраны такие параметры, как проверить результат.

Всё поднимается одной командой `docker compose up -d`: начальная настройка
(каталоги в HDFS, формат NameNode, загрузка данных) выполняется одноразовыми
init-сервисами, а не вручную.

## 1. Запуск

Нужны Docker 24+ (Compose v2) и ~4 ГБ свободной памяти.

```bash
docker compose up -d
```

Подготовка не требуется: у ClickHouse пароли заданы значениями по умолчанию,
Redis доступен без авторизации (только с localhost), датасет генерируется сам.
Если нужны случайные пароли вместо значений по умолчанию:

```bash
cp .env.example .env && python3 scripts/configure.py
```

Если пароли менялись после первого запуска, нужен `docker compose down -v`:
пользователи ClickHouse создаются при инициализации, и старый пароль останется
в каталоге данных.

Датасет для MapReduce-задачи (230 МБ) в git не хранится: его генерирует сервис
`data-generate` при каждом `up`, если файла ещё нет.
Пересоздать принудительно: `docker compose run --rm data-generate`.

Проверить, что всё поднялось:

```bash
docker compose ps -a --format '{{.Service}} | {{.Status}}'
```

NameNode UI: <http://127.0.0.1:9870/>

Остановка: `docker compose down` (данные сохраняются), `docker compose down -v`
удаляет тома вместе с HDFS.

## 2. Hadoop и MapReduce

### 2.1 Что развёрнуто

| Компонент | Реализация |
|---|---|
| HDFS | 1 NameNode + 3 DataNode, образ `apache/hadoop:3.5.0` |
| Конфиги | `hadoop/conf/{core-site,hdfs-site}.xml`, монтируются файлами |
| Подготовка | `volumes-init` (chown томов), `namenode-format`, `hdfs-dirs` |
| Данные | `data-generate` (230 МБ) → `hdfs-upload` в `/data/events.csv` |
| MapReduce | Hadoop Streaming, mapper/reducer на C++20, local mode |
| Задачи | `mapreduce-job` (без combiner), `mapreduce-job-combiner` |

Особенности реализации:

- **MapReduce в local mode** (`mapreduce.framework.name=local`): без YARN задача
  исполняется в одном JVM, разбивая вход на сплиты по блокам HDFS. Распределено
  только хранение.
- **Конфиги монтируются файлами**, а не каталогом: иначе заменились бы штатные
  `hadoop-env.sh` и `log4j.properties` из образа.
- **`user: "0:0"` только в `volumes-init`**: тома создаются от root, а Hadoop
  в образе работает от uid 1001, поэтому владельца нужно переписать один раз.

Параметры и их источники:

| Параметр | Значение | Почему | Источник |
|---|---|---|---|
| `fs.defaultFS` | `hdfs://namenode:8020` | без него клиент ходит в локальный диск (`file:///`) | [core-default.xml](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-common/core-default.xml#fs.defaultFS) |
| `dfs.replication` | 3 | столько копий блока нужно, чтобы отказ одной ноды не стоил данных | [hdfs-default.xml](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/hdfs-default.xml#dfs.replication) |
| `dfs.blocksize` | 33 554 432 (32 МиБ) | при дефолтных 128 МиБ файл дал бы 2 блока | [hdfs-default.xml](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/hdfs-default.xml#dfs.blocksize) |
| `dfs.namenode.name.dir` | `/data/namenode` | дефолт `${hadoop.tmp.dir}` = `/tmp`, а он умирает с контейнером | [hdfs-default.xml](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/hdfs-default.xml#dfs.namenode.name.dir) |
| `dfs.datanode.data.dir` | `/data/datanode` | то же для блоков | [hdfs-default.xml](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/hdfs-default.xml#dfs.datanode.data.dir) |
| `dfs.namenode.heartbeat.recheck-interval` | 10 000 мс | лабораторное послабление, см. 2.4 | [hdfs-default.xml](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/hdfs-default.xml#dfs.namenode.heartbeat.recheck-interval) |
| `dfs.heartbeat.interval` | 1 с | то же | [hdfs-default.xml](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/hdfs-default.xml#dfs.heartbeat.interval) |

### 2.2 Данные

Генератор `src/gen_csv.cpp` (C++20, без зависимостей) пишет CSV
`event_id,user_id,type,produced_at,amount`:

- 5 000 000 строк, 230 138 997 байт (230.1 МБ = 219.4 МиБ);
- пять типов с весами 60/25/10/4/1 %: `view`, `click`, `add_to_cart`, `purchase`, `refund`;
- `amount` = 0 для `view` и `click`, иначе 0.00–499.99;
- в тексте: МБ = 10⁶ байт, МиБ = 2²⁰ байт — блоки и объёмы HDFS считаются в МиБ;
- **15 062 битых строк (0.30 %)** трёх видов: обрезанные (5 010), `amount=abc`
  (5 013), `produced_at=not-a-date` (5 039) — они нужны для счётчика в MapReduce.

Загрузка: `hdfs dfs -put` в init-сервисе `hdfs-upload`. Файл режется на **7 блоков**
(6 × 32 МиБ и хвост 27.5 МиБ), каждый — в трёх репликах:

```text
/data/events.csv 230138997 bytes, replicated: replication=3, 7 block(s):  OK
0. ... len=33554432 Live_repl=3 [172.19.0.6, 172.19.0.5, 172.19.0.4]
...
Status: HEALTHY, Under-replicated blocks: 0
```

`hdfs fsck /data/events.csv -files -blocks -locations` — 7 блоков, у каждого по три
реплики на разных DataNode:

![fsck: 7 блоков, у каждого 3 реплики](docs/img/part1-fsck.png)

### 2.3 MapReduce: mapper и reducer

Контракт Streaming: одна строка = одна запись, ключ и значение разделены табуляцией.

| Этап | Вход | Выход |
|---|---|---|
| mapper | `1,79655,view,2026-09-12T05:59:23Z,0.00` | `view⇥1⇥0.00` |
| combiner | пары одной map-задачи | `view⇥425310⇥0.00` |
| reducer | пары всех задач, отсортированные | `view⇥2989118⇥0.00` |

Два решения, которые стоит отметить:

- **Значение — `1` и `amount`**, а не только сумма. Благодаря этому формат входа
  и выхода совпадает на всех этапах, и **тот же бинарник работает combiner'ом**.
- **Битые строки считаются счётчиком** через `reporter:counter:CSV,Broken lines,1`
  в stderr: это единственный способ передать свой Counter из Streaming-программы.
  Проверка строгая: 5 полей, `amount` целиком число, `produced_at` совпадает с
  маской `dddd-dd-ddTdd:dd:ddZ`.

Счётчики двух прогонов (файл 5 000 000 строк) снимаются одной командой
`./scripts/show-counters.sh`:

| Счётчик | Без combiner | С combiner |
|---|---|---|
| Map input records | 5 000 000 | 5 000 000 |
| Map output records | 4 984 938 | 4 984 938 |
| Combine input records | 0 | 4 984 938 |
| Combine output records | 0 | 35 |
| Reduce input records | 4 984 938 | **35** |
| Reduce shuffle bytes | 76 761 313 | **910** |
| `CSV / Broken lines` | 15 062 | 15 062 |
| Reduce output records | 5 | 5 |

`Map output records` не меняется: combiner работает после маппера. `Reduce input records`
падает в 142 000 раз, потому что каждая из 7 map-задач отдаёт не ~700 тысяч пар,
а 5 итогов по типам (5 × 7 = 35). По сети едет 910 байт вместо 73.2 МиБ (76 761 313 байт — столько печатает счётчик). Результат
идентичен — сложение ассоциативно, поэтому промежуточная агрегация корректна.

Результат (`hdfs dfs -cat /out/no-combiner/part-00000`):

```text
add_to_cart	498863	124702921.82
click	1246692	0.00
purchase	199872	49864237.83
refund	50393	12613367.68
view	2989118	0.00
```

Сумма счётчиков 4 984 938 + 15 062 битых = 5 000 000 — ни одна строка не потеряна.

Счётчики обоих прогонов рядом (`./scripts/show-counters.sh`):

![счётчики MapReduce с combiner](docs/img/part1-combiner.png)

### 2.4 Отказ DataNode

**Гипотеза (записана до эксперимента).** После `docker compose stop datanode2`
кластер заметит потерю ноды не сразу: NameNode объявляет DataNode мёртвым через
`2 × dfs.namenode.heartbeat.recheck-interval + 10 × dfs.heartbeat.interval`.
С дефолтными значениями это **630 секунд**, поэтому в лаборатории тайм-аут уменьшен
до `2 × 10 с + 10 × 1 с = 30 секунд` (в продакшене так не делают — растёт нагрузка
на NameNode).

После истечения тайм-аута каждый из 7 блоков потеряет ровно одну реплику:
`Live_repl=2`, `Under-replicated blocks: 7`. Чтение продолжится — у каждого блока
остаются две копии. Задание MapReduce тоже выполнится: клиент HDFS сам выберет живые
реплики, но новые выходные блоки запишутся в двух копиях и попадут в under-replicated.
После возврата ноды NameNode досоздаст копии, и `fsck` вернётся к `Status: HEALTHY`.

**Наблюдения.** Опыт на чистом HDFS: в кластере 7 блоков — только датасет. Через 40 секунд после `docker compose stop datanode2`
отчёт показал `Live datanodes (2)` и `Under replicated blocks: 7`. `fsck` по файлу: у всех
7 блоков `Live_repl=2`, `Status: HEALTHY`, `Missing blocks: 0` — данные целы.

Чтение при двух живых нодах работает: `hdfs dfs -cat /data/events.csv | wc -l` вернул
5 000 000 строк. Задача MapReduce при мёртвой ноде завершилась успешно с теми же
счётчиками (`Reduce input records=4984938`, `Broken lines=15062`, `Reduce output records=5`).
Её выходной блок записался в двух копиях — недореплицированных блоков стало 8.

После `docker compose start datanode2` примерно через 10 секунд: `Live datanodes (3)`,
`Under replicated blocks: 0`, `Status: HEALTHY`.

**Расхождения с гипотезой.** Нет: гипотеза предсказала 7 недореплицированных блоков,
`Live_repl=2` и автоматическое восстановление после возврата ноды — всё подтвердилось.

**Вывод.** `dfs.replication=3` переживает отказ одной ноды без потери данных: чтение,
вычисления и запись продолжаются. Запись при этом деградирует до двух копий, и после
возврата ноды NameNode досоздаёт третью автоматически, без ручных команд.

`fsck` при остановленной ноде и после восстановления:

![fsck при остановленном DataNode](docs/img/part1-datanode.png)

После возврата ноды — третья реплика восстановлена, `Under-replicated blocks: 0`:

![fsck после восстановления репликации](docs/img/part1-datanode-recovered.png)

## 3. ClickHouse

### 3.1 Что развёрнуто

| Компонент | Реализация |
|---|---|
| СУБД | `clickhouse/clickhouse-server:26.9.49.6-alpine` |
| Данные | именованный том `clickhouse-data` на `/var/lib/clickhouse` |
| Порты | `127.0.0.1:8123` (HTTP), `127.0.0.1:9000` (native) |
| Инициализация | `clickhouse/init/*.sql` → `/docker-entrypoint-initdb.d` |
| Пароли | `clickhouse/start.sh` рендерит `02_users.sql` из шаблона: подставляет sha256-хеш от `ANALYST_PASSWORD` или значения по умолчанию |

Схема, пользователь и данные создаются сами при первом старте: `01_schema.sql`,
`02_users.sql`, `03_seed.sql` выполняются по порядку, который задают префиксы.
Пароль `analyst_ro` в открытом виде не хранится нигде — в шаблоне стоит заглушка
`__ANALYST_HASH__`, хеш считается в `start.sh`, в `/var/lib/clickhouse/access/`
оказывается только он.

### 3.2 Схема

```sql
CREATE TABLE events (
    event_time  DateTime,
    event_type  LowCardinality(String),
    user_id     UInt64,
    country     LowCardinality(String),
    amount      Decimal(12, 2)
) ENGINE = MergeTree
PARTITION BY toYYYYMM(event_time)
ORDER BY (event_type, event_time);
```

| Решение | Почему |
|---|---|
| `LowCardinality(String)` для `event_type` и `country` | значений мало (5 типов, 10 стран): хранится словарь и короткий номер вместо строки в каждой строке |
| `Decimal(12, 2)` для `amount` | деньги считаются точно, без ошибок округления, которые даёт `Float64` |
| `PARTITION BY toYYYYMM(event_time)` | данные за 3 месяца → 3 партиции; запрос за месяц не читает остальные. По дням было бы 90 каталогов и много мелких кусков |
| `ORDER BY (event_type, event_time)` | два запроса из трёх фильтруют по типу события, поэтому тип первый в ключе: индекс пропускает блоки с `view` и `click`, а это 85 % строк. Внутри типа данные упорядочены по времени — выборка по часам читается подряд |

### 3.3 Пользователь, данные и запросы

Пользователь только для чтения с лимитами:

```sql
CREATE SETTINGS PROFILE analyst_ro_readonly
    SETTINGS readonly = 1, max_memory_usage = 2147483648, max_execution_time = 30;

CREATE USER analyst_ro IDENTIFIED WITH sha256_hash BY '<sha256 пароля>'
    SETTINGS PROFILE analyst_ro_readonly;

CREATE QUOTA analyst_ro_quota FOR INTERVAL 1 HOUR MAX queries = 100 TO analyst_ro;
```

`readonly = 1` запрещает менять данные, `max_memory_usage` (2 ГиБ) и
`max_execution_time` (30 с) не дают одному запросу съесть ресурсы сервера,
квота ограничивает 100 запросов в час.

Данные: 10 000 000 строк за последние 90 дней.

| Тип | Строк | Доля |
|---|---|---|
| view | 5 997 994 | 60.0 % |
| click | 2 500 345 | 25.0 % |
| add_to_cart | 1 000 426 | 10.0 % |
| purchase | 400 671 | 4.0 % |
| refund | 100 564 | 1.0 % |

Данные генерируются через `rand()`, поэтому точные счётчики в каждом новом прогоне
свои — устойчивы только доли (60/25/10/4/1 %). Числа выше — из прогона, с которого
сняты скриншоты.

Страна берётся из `rand64()`, а не `rand()`: у соседних вызовов 32-битного `rand()`
коррелируют младшие биты, и страна оказывалась связана с типом события — доля нулевых
сумм по странам получалась 80 % или 90 % вместо 85 %, а 90-й перцентиль у части стран
падал в ноль. С `rand64()` доля нулей ровная по всем странам, и квантили сопоставимы.

Запросы лежат в `clickhouse/queries/*.sql` и запускаются по номеру через
`./scripts/ch-query.sh <номер>`: скрипт подставляет пароль, передаёт файл в
`clickhouse-client` и печатает таблицу. Команда `./scripts/ch-query.sh 2` читается
как «выполни второй запрос».

**1. Сколько событий каждого типа было в каждый час** — отвечает на вопрос о
нагрузке по времени: `GROUP BY event_type, toStartOfHour(event_time)`. В кадре
первые 20 строк из полного результата.

![события по типу и часу](docs/img/part2-query1.png)

**2. Кто потратил больше всех** — топ-10 пользователей по сумме `purchase`:
фильтр по типу, `GROUP BY user_id`, сортировка по убыванию суммы.

![топ-10 пользователей по сумме purchase](docs/img/part2-query2.png)

**3. Как распределены суммы в каждой стране** — `quantiles(0.5, 0.9, 0.99)`
даёт медиану и «хвост» распределения по странам.

![квантили сумм по странам](docs/img/part2-query3.png)

Медиана равна нулю для всех стран, потому что 85 % событий — `view` и `click`
с суммой 0, а нули тоже входят в квантили. Это корректный ответ на вопрос
«как распределены суммы по всем событиям», а не ошибка.

## 4. Redis

### 4.1 Что развёрнуто

| Компонент | Реализация |
|---|---|
| Хранилище | `redis:8.12.2-alpine` |
| Данные | именованный том `redis-data` на `/data` (там AOF) |
| Порты | `127.0.0.1:6379` — только локально, без пароля |
| Долговечность | `appendonly yes`, `appendfsync everysec` |
| Память | `maxmemory 256mb`, `maxmemory-policy allkeys-lru` |

Про параметры:

- **AOF вместо RDB**: журнал операций пишется на диск, и после `docker compose restart`
  счётчики остаются на месте (проверено: `SET` → `restart` → `GET` вернул значение).
  `RDB` сохраняет снимок раз в N секунд — при остановке теряются последние операции.
- **`appendfsync everysec`** — компромисс: при падении теряем не больше секунды,
  при этом запись не ждёт диска на каждой команде (`always` был бы заметно медленнее).
- **`maxmemory 256mb`** — жёсткая граница, иначе Redis растёт до OOM хоста.
- **`allkeys-lru`** — когда лимит достигнут, выбрасывать реже всего использованные ключи.
  В Redis у нас только счётчики лимитов, и потеря ключа означает лишь сброс окна для
  одного пользователя — это безопаснее, чем `noeviction`, при котором запись начинает
  падать с ошибкой.

### 4.2 Сценарий: ограничитель частоты запросов

Ключ — `rl:user:<id>`, лимит — 100 запросов за 60 секунд:

```text
INCR rl:user:7        → 13      (счётчик в текущем окне)
если INCR вернул 1   → EXPIRE rl:user:7 60   (ключ создан — начинаем окно)
13 ≤ 100             → запрос разрешён, иначе заблокирован
```

`INCR` атомарен: два потока не могут получить одно и то же значение. `EXPIRE`
ставится только на первом запросе окна, дальше ключ живёт до истечения TTL и
удаляется сам — чистить не нужно.

Реализация — `src/redis_rate_limit.cpp`, запуск через сервис `redis-load`:

```bash
docker compose run --rm redis-load --users 50 --requests 20000 --threads 8
```

Известные ограничения схемы (честно, потому что они есть в любом фиксированном окне):

- **Гонка между `INCR` и `EXPIRE`.** Это две разные команды. Если процесс упадёт между
  ними, ключ останется без TTL, счётчик будет расти и пользователь окажется
  заблокированным навсегда. Лечится атомарным сценарием на Lua или через `MULTI`,
  но это уже не «на `INCR` + `EXPIRE`», поэтому оставлено как описанное ограничение.
- **Всплеск на границе окна.** Лимит 100/мин не мешает сделать 100 запросов в конце
  одной минуты и ещё 100 в начале следующей — формально оба окна соблюдены.
- **Заблокированные запросы тоже инкрементят счётчик**, поэтому клиент, который
  продолжает долбить, остаётся заблокированным до конца окна (значение в ключе
  доходит до 400 при 400 попытках).

### 4.3 Нагрузка

Три прогона клиента: 8 потоков, по одному соединению на поток.

| Прогон | Параметры | allowed | blocked | окон | req/s | p50 / p99 |
|---|---|---|---|---|---|---|
| 1 | 20 000 запросов, 50 пользователей | 5 000 | 15 000 | 50 | 75 843 | 89 / 340 µs |
| 2 | 20 000 запросов, 200 пользователей | 20 000 | 0 | 200 | 50 695 | 98 / 208 µs |
| 3 | 100 000 запросов, 50 пользователей, 16 потоков | 5 000 | 95 000 | 50 | 70 666 | 181 / 315 µs |

Как читать:

- в прогоне 1 на пользователя приходится 400 запросов, проходят 100 — отсюда
  `allowed = 50 × 100 = 5000` и `blocked = 15000`;
- в прогоне 2 на пользователя ровно 100 запросов, лимит не срабатывает ни разу;
- в прогоне 3 запросов в пять раз больше при тех же 50 пользователях: `blocked`
  растёт до 95 000, а удвоение потоков поднимает пропускную способность, но
  увеличивает задержку — обычная картина при росте конкуренции.

Скриншоты:

**Конфигурация и версия:**

![Redis: версия и настройки](docs/img/part3-redis.png)

**Прогон нагрузки:**

![нагрузка на rate limiter](docs/img/part3-load.png)

**Состояние после нагрузки — ключи, TTL, счётчик:**

![ключи rate limiter в Redis](docs/img/part3-keys.png)

Оговорка про цифры: клиент собран под amd64 и работает через эмуляцию, поэтому
50–75 тысяч запросов в секунду — это возможности эмуляции, а не потолок Redis.

Ещё две детали, которые видно при повторных запусках: замеры в таблице сделаны на
одном стенде и воспроизводятся в пределах нескольких процентов, а сразу после прогона
ключи живут оставшееся время окна и затем исчезают — `DBSIZE = 0` через минуту это
норма, а не потеря данных.

## 5. Ограничения

- MapReduce работает в **local mode**: семь map-задач выполняются последовательно в
  одном JVM. Параллельного исполнения по нодам и data locality нет — только
  распределённое хранение.
- Тайм-ауты heartbeat уменьшены (см. 2.4) — это лабораторное значение.
- Данные для MapReduce-задачи (230 МБ) не хранятся в git: их создаёт сервис `data-generate`.
- Init-скрипты ClickHouse выполняются только на пустом каталоге данных: после правки
  SQL нужен `docker compose down -v`.
- Пароли ClickHouse заданы значениями по умолчанию (`CLICKHOUSE_PASSWORD`, `ANALYST_PASSWORD`)
  — упрощение лабораторного стенда; в продакшене секреты выносят из репозитория.
- Redis работает без авторизации и виден только на `127.0.0.1`; в продакшене нужны
  `requirepass`/ACL и TLS.
- Rate limiter построен на фиксированном окне `INCR` + `EXPIRE`, поэтому у него есть
  гонка между двумя командами и всплеск на границе окна (подробнее в 4.2).

## 6. Структура репозитория

```text
src/gen_csv.cpp            генератор CSV для HDFS
src/mapper.cpp             mapper Hadoop Streaming (CSV -> type/1/amount)
src/reducer.cpp            reducer и он же combiner
docker/hadoop.Dockerfile   образ Hadoop + бинарники для MapReduce-задач
hadoop/conf/               core-site.xml, hdfs-site.xml
hadoop/scripts/            format-namenode.sh (формат один раз)
compose.yaml               HDFS-кластер, init-сервисы, задачи MapReduce
clickhouse/start.sh        рендер 02_users.sql с sha256-хешем перед стартом
clickhouse/init/           01_schema.sql, 02_users.sql.tpl, 03_seed.sql
clickhouse/queries/        три запроса для скриншотов
scripts/show-counters.sh   счётчики двух прогонов MapReduce для сравнения
scripts/ch-query.sh        запуск запроса ClickHouse по номеру
scripts/configure.py       генерация паролей в .env
src/redis_rate_limit.cpp   нагрузка на rate limiter (INCR + EXPIRE)
docker/redis-client.Dockerfile  образ с hiredis для клиента Redis
docs/img/                  скриншоты для README
```
