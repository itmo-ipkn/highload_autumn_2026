# HW3. Большие данные и NoSQL: Hadoop, ClickHouse, Redis

Баранцев Андрей Витальевич, группа M4126, трек DevOps (GitHub: SweetMarine).

Три независимые части, каждая поднимается своим `docker compose`, вся начальная настройка
(генерация данных, каталоги в HDFS, MapReduce-задача, таблицы, пользователи, наполнение) делается
одноразовыми init-сервисами и init-скриптами, руками ничего делать не нужно.

| Часть | Что внутри | Порты на хосте |
|---|---|---|
| [`hadoop/`](hadoop) | HDFS: 1 NameNode + 3 DataNode, YARN (RM + NM), генератор CSV, загрузка в HDFS, MapReduce на Java | 9870 (NameNode UI), 8088 (YARN UI), 8042 |
| [`clickhouse/`](clickhouse) | ClickHouse 25.8.33.6, таблица `events` на 10 млн строк, пользователь `analyst_ro` | 8123 (HTTP), 9000 (native) |
| [`redis/`](redis) | Redis 7.4.2 с AOF и `maxmemory`, rate limiter на `INCR + EXPIRE`, генератор нагрузки | 127.0.0.1:6379 |

## Запуск

```bash
# всё сразу (root docker-compose.yml подключает три compose-файла через include)
docker compose up -d --build

# или по частям — так удобнее, у каждой части свой проект и свои volume
cd hadoop     && docker compose up -d --build   # ~3 мин: генерация 220 МБ, загрузка, 2 запуска MapReduce
cd clickhouse && docker compose up -d --wait    # ~1 мин: схема, пользователи, 10 млн строк
cd redis      && docker compose up -d --build   # Redis + один прогон нагрузки (20 с)
```

Выбирайте один из двух способов: при запуске обоими сразу контейнеры будут конфликтовать по портам.
Посмотреть, что сделали init-сервисы: `docker compose logs generator hdfs-init mapreduce` (в `hadoop/`),
`docker compose logs loadgen` (в `redis/`).

Учётные данные (это стенд для ДЗ, поэтому пароли лежат открыто, в конфигах только sha256):

* ClickHouse `default` / `default_pass_2026` (переопределяется в `.env`, см. `.env.example`)
* ClickHouse `analyst_ro` / `analyst_pass_2026`

Скриншоты и скринкаст сняты с реального экрана (GNOME, Wayland): команда запускается в полноэкранном
терминале Ptyxis, экран захватывается через `org.gnome.Shell.Screencast` (D-Bus API записи экрана GNOME).
Скрипты — в [`scripts/capture/`](scripts/capture): `screenshots.sh` (все скриншоты), `record-screencast.sh`
(запись ролика по сценарию `demo.sh`). Выполненная команда видна в первой строке каждого скриншота.

```
.
├── docker-compose.yml          # include трёх частей
├── hadoop/
│   ├── docker-compose.yml      # namenode, datanode-1..3, resourcemanager, nodemanager + generator, hdfs-init, mapreduce
│   ├── hadoop.env              # *-site.xml в виде переменных окружения образа apache/hadoop
│   ├── generator/gen_events.py # CSV с событиями + expected.json с эталонными агрегатами
│   ├── mapreduce/              # EventStats.java + Dockerfile (компиляция против jar-ов того же образа)
│   └── scripts/                # hdfs-init.sh, run-jobs.sh, compare.sh, show-fsck.sh, datanode-failure.sh
├── clickhouse/
│   ├── docker-compose.yml
│   ├── users.d/default-user.xml  # sha256 пароля default + access_management
│   ├── initdb/01_schema.sql 02_users.sql 03_seed.sql
│   ├── queries/                # запросы из п.5
│   └── scripts/                # show-setup.sh, query.sh
├── redis/
│   ├── docker-compose.yml  redis.conf
│   ├── loadtest/               # ratelimit_load.py + Dockerfile
│   └── scripts/                # show-config.sh, live-stat.sh, distributed.sh
├── scripts/capture/            # съёмка скриншотов и скринкаста с реального экрана
└── docs/                       # img/ — скриншоты, logs/ — логи эксперимента с DataNode, screencast.mp4
```

---

## Часть 1. Hadoop и MapReduce

### Кластер

`apache/hadoop:3.4.1`, конфигурация задаётся переменными окружения в [`hadoop/hadoop.env`](hadoop/hadoop.env)
(entrypoint образа превращает `HDFS-SITE.XML_dfs.replication=3` в `hdfs-site.xml`).

* **NameNode** (`namenode`, 172.30.0.10) форматируется только при первом старте (`ENSURE_NAMENODE_DIR`),
  метаданные в volume `namenode`. Healthcheck проверяет через JMX, что NameNode в состоянии `active`.
* **3 DataNode** (`datanode-1..3` = 172.30.0.11..13), у каждого свой volume — после `stop/start` реплики остаются на диске.
  Статические IP нужны только для того, чтобы вывод `fsck` (там IP) было легко читать.
* `dfs.replication=3`, **`dfs.blocksize=32 MiB`** → файл 220 МиБ разбивается на 7 блоков.
* Для эксперимента с отказом ускорено обнаружение мёртвого DataNode:
  `dfs.heartbeat.interval=3s`, `dfs.namenode.heartbeat.recheck-interval=15s` →
  DataNode считается мёртвым через `2·15 + 10·3 = 60 с` (по умолчанию ~10,5 мин).
* **YARN**: ResourceManager + один NodeManager (4 ГБ / 4 vCPU), контейнеры map/reduce/AM по 512 МБ.
  `maximum-am-resource-percent=0.5`, иначе на маленьком NodeManager ApplicationMaster не стартует.

Init-цепочка (`depends_on` с `service_completed_successfully`):

1. `generator` (python:3.12-slim) — [`gen_events.py`](hadoop/generator/gen_events.py) пишет
   `events.csv` в volume `gen` и `expected.json` с эталонными агрегатами (повторно не генерирует, если файл уже есть);
2. `hdfs-init` — ждёт выхода из safe mode и 3 живых DataNode, создаёт `/data/events`, `/data/expected`, `/out`
   и загружает файл (через временное имя + `mv`, чтобы задача не увидела недозагруженный файл);
3. `mapreduce` — запускает задачу два раза (с combiner и без) и печатает сравнение счётчиков.

### 1.1. Данные

CSV `event_id,user_id,type,produced_at,amount`, **230 734 239 байт (220 МиБ), 3 260 000 строк** + заголовок.
Типы с неравномерными весами (view 60%, click 25%, add_to_cart 9%, purchase 5%, refund 1%), `user_id` 1..100 000
со смещением к маленьким id, время — 3 месяца, `amount` = 0 для view/click и логнормальный для денежных событий.
**0,2% строк испорчены специально** (5 видов: не то число полей, `N/A` вместо суммы, неизвестный тип, пустая строка,
нечисловой `user_id`) — их должна отсеять задача. Генератор пишет, сколько каких испорченных строк он сделал.

### 1.2. Блоки и реплики (`hdfs fsck -files -blocks -locations`)

![fsck](docs/img/hadoop-1-hdfs-fsck.png)

7 блоков (6 × 32 МиБ + 28 МиБ), у каждого `Live_repl=3`, по одной реплике на каждом DataNode
(при трёх узлах и RF=3 по-другому и не разложить). Порядок узлов в списке разный — это порядок, в котором
клиент будет читать реплики. На каждом DataNode ~223 МБ — полная копия файла.

### 1.3. MapReduce-задача

[`EventStats.java`](hadoop/mapreduce/src/hw3/EventStats.java), Java MapReduce API, собирается в Docker multi-stage
сборкой `javac` против jar-ов из того же образа `apache/hadoop:3.4.1` (без Maven и скачивания зависимостей).

* **Mapper**: разбирает строку, при ошибке увеличивает пользовательский счётчик группы `BadRecords`
  (`EMPTY_LINE`, `BAD_FIELD_COUNT`, `BAD_USER_ID`, `UNKNOWN_TYPE`, `BAD_AMOUNT`) и пропускает строку;
  заголовок отдельно считается в `Records.HEADER`. Выдаёт `(type, CountSum(1, amount_cents))`.
* Сумма хранится **в копейках (`long`)** — без `double`, чтобы суммы точно совпадали с эталоном и не зависели
  от порядка сложения (а он с combiner и без него разный).
* **Reducer** складывает `count` и `cents`. Операция ассоциативна и коммутативна, вход и выход одного типа —
  поэтому тот же класс используется как **combiner** (`--combiner` / `--no-combiner`).

Результат совпадает с `expected.json` генератора до копейки, счётчики битых строк — тоже (1360 / 1288 / 1355 / 1337 / 1294).

### 1.4. Combiner: сравнение счётчиков

![combiner](docs/img/hadoop-2-mapreduce-combiner.png)

| Счётчик | С combiner | Без combiner |
|---|---:|---:|
| Map output records | 3 253 366 | 3 253 366 |
| Combine input records | 3 253 366 | 0 |
| Combine output records | **35** | 0 |
| Reduce input records | **35** | **3 253 366** |
| Reduce shuffle bytes | 945 | 78 405 360 |
| Spilled Records | 70 | 6 506 732 |

**Почему так.** `Map output records` одинаковый — mapper один и тот же, он выдаёт одну запись на каждую валидную
строку (3 260 001 входных − 6 634 битых − 1 заголовок). Combiner запускается на стороне map, когда буфер
вывода сбрасывается на диск (spill), и сворачивает записи с одинаковым ключом. Ключей всего 5 (типы событий),
каждый из 7 map-тасков сделал один spill, поэтому из каждого таска выходит 5 записей: `7 × 5 = 35` —
ровно столько и приходит в reducer. Без combiner в reducer по сети едет каждая запись — 3,25 млн записей и
78 МБ вместо 945 байт (в ~83 000 раз больше), и столько же записей пишется на диск при spill/merge.
`Reduce input groups = 5` в обоих случаях, результат побайтно одинаковый (`outputs identical: YES`).

Combiner — оптимизация, а не гарантия: Hadoop может вызвать его 0, 1 или несколько раз, поэтому корректно
так делать только для ассоциативных/коммутативных операций с одинаковыми типами входа и выхода (сумма и
количество — да; среднее «в лоб» — нет, поэтому и передаётся пара count+sum).

### 1.5. Отказ DataNode

**Гипотеза (записана до эксперимента).**

1. После `docker compose stop datanode-3` NameNode ещё ~60 с считает узел живым (ждёт heartbeat), потом
   помечает его dead.
2. После этого `fsck` покажет **все блоки under-replicated** (2 живые реплики из 3), `Missing blocks: 0`,
   статус останется `HEALTHY` — недореплицированность не порча, данные целы.
3. Дореплицировать NameNode ничего не сможет: живых узлов 2, а две реплики одного блока на один DataNode не кладутся.
   Блоки так и останутся с 2 репликами, пока узел не вернётся.
4. Чтение файла и MapReduce-задача работают без ошибок — у каждого блока есть 2 живые реплики.
   Новые файлы (вывод задачи) запишутся только с 2 репликами — тоже under-replicated.
5. После `docker compose start datanode-3` узел пришлёт block report со своими старыми репликами (они в volume),
   поэтому старые блоки снова станут 3/3 почти сразу, без копирования 220 МБ. Копировать придётся только
   блоки, записанные во время отказа.

**Как проверялось:** [`hadoop/scripts/datanode-failure.sh`](hadoop/scripts/datanode-failure.sh) — останавливает
DataNode, ждёт, пока NameNode увидит 2 живых узла, снимает `fsck`, читает файл целиком, запускает задачу,
возвращает узел и ждёт `under-replicated = 0`. Сырые логи — в [`docs/logs/`](docs/logs).

Остановка узла и `fsck` после того, как NameNode признал его мёртвым:

![datanode stopped](docs/img/hadoop-3-datanode-step1.png)

Чтение файла и MapReduce-задача при остановленном узле:

![read and job](docs/img/hadoop-4-datanode-step2.png)

Узел вернули:

![datanode back](docs/img/hadoop-5-datanode-step3.png)

**Результат — гипотеза подтвердилась полностью:**

* узел остановлен в 20:28:47, NameNode объявил его dead в 20:29:49 (~62 с, по формуле 60 с + интервал опроса);
* `Under-replicated blocks: 25 (100%)`, `Average block replication: 2.0`, `Missing replicas: 25 (33%)`,
  `Missing blocks: 0`, статус `HEALTHY`; у блоков `Live_repl=2` и в списке только datanode-1 и datanode-2;
* `hdfs dfs -cat | wc -l` прочитал все 3 260 001 строку за 2,5 с;
* задача отработала (`completed successfully`), результат тот же, `Reduce input records=35`; её вывод
  записан с 2 репликами: `Target Replicas is 3 but found 2 live replica(s)`;
* после `start` узел вернулся за ~12 с, `under-replicated` сразу стал 0, все 28 блоков (включая вывод задачи,
  записанный во время отказа, — его NameNode докопировал на datanode-3) имеют 3 реплики.

Вывод: при RF=3 потеря одного DataNode не влияет ни на чтение, ни на вычисления; кластер работает в
«деградированном» режиме, при котором следующий отказ ещё переживается (останется 1 реплика), но
восстановить RF без третьего узла нельзя. Если бы DataNode было 4+, NameNode сам начал бы копировать
недостающие реплики на оставшиеся узлы сразу после объявления узла мёртвым.

---

## Часть 2. ClickHouse

### 2.1. docker-compose

[`clickhouse/docker-compose.yml`](clickhouse/docker-compose.yml):

* образ **`clickhouse/clickhouse-server:25.8.33.6`** — фиксированная версия (LTS-ветка 25.8), не `latest`;
* именованный volume `clickhouse-data:/var/lib/clickhouse`, порты **8123** и **9000**;
* `./initdb` смонтирован в `/docker-entrypoint-initdb.d`, файлы `01_schema.sql`, `02_users.sql`, `03_seed.sql`
  применяются по порядку и только при первом старте (пустой volume);
* healthcheck считает контейнер здоровым, только когда в `events` уже ≥ 10 млн строк,
  поэтому `docker compose up --wait` возвращается после окончания наполнения.

### 2.2. Схема ([`01_schema.sql`](clickhouse/initdb/01_schema.sql))

```sql
CREATE TABLE default.events (
    event_time DateTime, event_type LowCardinality(String), user_id UInt64,
    country LowCardinality(String), amount Decimal(12, 2)
) ENGINE = MergeTree
PARTITION BY toYYYYMM(event_time)
ORDER BY (event_type, event_time, user_id);
```

* **`PARTITION BY toYYYYMM`** — 3 месяца данных → 3 партиции. Помесячно удобно удалять старые данные
  (`DROP PARTITION`), а запросы с фильтром по времени не читают лишние месяцы. Дробнее (по дням)
  не нужно: получилось бы 91 партиция по ~110 тыс. строк, много мелких кусков.
* **`ORDER BY (event_type, event_time, user_id)`**: у `event_type` 5 значений — он первым, длинные серии
  одинаковых значений хорошо сжимаются, а `WHERE event_type = 'purchase'` (запрос 2) читает ~5% гранул.
  Внутри типа — сортировка по времени: под отчёты «тип × час» (запрос 1) и фильтры по диапазону времени.
* `LowCardinality(String)` для `event_type` и `country` — словарное кодирование, 10 млн строк занимают 81 МиБ
  на диске (210 МиБ без сжатия).

### 2.3. Пользователи ([`02_users.sql`](clickhouse/initdb/02_users.sql))

* `analyst_ro` — `IDENTIFIED WITH sha256_hash BY '7e7b…'` (в репозитории только хеш),
  профиль `analyst_ro_profile`: `readonly = 1`, `max_memory_usage = 2 GiB`, `max_execution_time = 30`;
  `GRANT SELECT ON default.events`;
* квота `analyst_ro_quota`: `FOR INTERVAL 1 hour MAX queries = 100`;
* **пароль `default`** не пустой и тоже хранится как sha256: [`users.d/default-user.xml`](clickhouse/users.d/default-user.xml)
  (`<password remove="1"/>` + `<password_sha256_hex>`), там же `access_management=1`, чтобы `default` мог
  создавать пользователей SQL-запросами. `CLICKHOUSE_SKIP_USER_SETUP=1` не даёт entrypoint-у перезаписать
  это своим файлом с паролем открытым текстом; `CLICKHOUSE_PASSWORD` нужен только entrypoint-у,
  чтобы выполнить init-скрипты.

### 2.4. Наполнение ([`03_seed.sql`](clickhouse/initdb/03_seed.sql))

Один `INSERT … SELECT … FROM numbers(10000000)`:

* время — равномерно по 91 дню (2026-09-01 … 2026-11-30), внутри суток нормальное распределение вокруг 14:00 UTC
  (σ = 5 ч, с переносом через полночь) — видно на графике в запросе 1;
* `user_id` = `1 + floor(u² · 100000)`, u ~ U(0,1) — диапазон 1..100 000, маленькие id — «активные» пользователи;
* `event_type` — через `rand() % 1000` с весами 60 / 25 / 9 / 4,5 / 1,5 %;
* `amount` = 0 для view/click, для остальных `exp(randNormal(μ, σ))` — логнормальное (длинный правый хвост),
  плюс множитель по стране (US/DE платят больше, UZ/AM меньше), чтобы квантили по странам различались.

![setup](docs/img/ch-1-setup.png)

На скриншоте: 10 000 000 строк в 3 партициях, распределение типов, настройки профиля и квоты,
и проверки — `analyst_ro` может читать, но `INSERT` → `ACCESS_DENIED`, `SET readonly = 0` → `READONLY`,
`default` без пароля → `REQUIRED_PASSWORD`, использование квоты считается.

### 2.5. Запросы (выполняются от `analyst_ro`, [`clickhouse/queries/`](clickhouse/queries))

```bash
cd clickhouse && bash scripts/query.sh q2_top_buyers.sql
```

**5.1. Число событий по `event_type` и `toStartOfHour(event_time)`** — полный результат 10 920 групп
(5 типов × 91 день × 24 часа), на скриншоте начало и тот же запрос, развёрнутый по типам за один день
с `bar()` — виден суточный профиль нагрузки.

![q1](docs/img/ch-2-q1-by-type-hour.png)

**5.2. Топ-10 пользователей по сумме `purchase`** — из-за смещённого распределения `user_id` наверху
маленькие id; запрос читает только гранулы `event_type = 'purchase'` (первый ключ сортировки).

![q2](docs/img/ch-3-q2-top-buyers.png)

**5.3. `quantiles(0.5, 0.9, 0.99)(amount)` по странам.** Берутся только события с `amount > 0`:
у view/click сумма всегда 0, это 85% строк, и иначе медиана везде была бы 0. Хвост логнормального
распределения хорошо виден: p99 почти в 10 раз больше медианы. `quantiles` — приближённые (reservoir sampling),
для точных есть `quantilesExact`.

![q3](docs/img/ch-4-q3-quantiles.png)

---

## Часть 3. Redis: rate limiter на `INCR + EXPIRE`

### 3.1. Настройка ([`redis/redis.conf`](redis/redis.conf))

* `redis:7.4.2`, данные в volume `redis-data:/data`, порт опубликован только на `127.0.0.1` (без пароля).
* **AOF**: `appendonly yes`, `appendfsync everysec` — fsync раз в секунду: при падении теряется не больше ~1 с
  счётчиков, зато `INCR` не ждёт диска (`always` делал бы fsync на каждую запись). Включён multi-part AOF
  с RDB-преамбулой и авто-rewrite при росте в 2 раза. RDB-снапшоты (`save`) выключены — достаточно AOF.
* **`maxmemory 128mb`**, **`maxmemory-policy volatile-ttl`**.

**Почему `volatile-ttl`.** Все ключи лимитера живут одно окно и создаются с TTL. Если память кончится,
`volatile-ttl` вытесняет ключи с ближайшим истечением — это счётчики окон, которые и так вот-вот закончатся,
поэтому вытеснение почти не влияет на текущие лимиты. Ключи без TTL (служебный хеш `audit:allowed`,
по которому проверяется корректность) не вытесняются никогда. Альтернативы:

* `noeviction` — при заполнении `INCR` начнёт падать с OOM, и лимитер либо пропустит всех (fail-open),
  либо всем откажет (fail-closed) — это хуже, чем потерять несколько счётчиков старых окон;
* `allkeys-lru` / `allkeys-lfu` — могли бы вытеснить и ключи без TTL;
* `volatile-lru` — тоже допустимо, но LRU лишь приближённо отражает «скоро истечёт»; у лимитера TTL
  и есть точная информация о том, какой ключ скоро станет не нужен.

Оценка: ключ окна (`rl:bot-01:1797094567`, число, TTL) занимает ~100 байт → 128 МБ хватает на ~1 млн
одновременно активных окон (клиентов), под нагрузкой из теста используется ~3 МБ.

![config](docs/img/redis-1-config-aof.png)

На скриншоте ещё и проверка AOF: после `docker compose restart redis` все ключи на месте; видно и то, что
AOF уже один раз переписался (`aof_rewrites:1`, base-файл уже не первый — `.3.base.rdb`) — после нагрузочных прогонов в
incr-файле накопились сотни тысяч `INCR`, а в памяти от них почти ничего не осталось (ключи истекли).

### 3.2. Сценарий

Fixed window: ключ `rl:{client}:{epoch_second / window}`, проверка — одна транзакция:

```
MULTI
  INCR   rl:{client}:{window}            -> n
  EXPIRE rl:{client}:{window} 2 NX       # TTL ставится один раз, на первом запросе окна
EXEC
allowed = n <= LIMIT
```

* `MULTI/EXEC` — `INCR` и `EXPIRE` выполняются атомарно и за один round trip: не бывает ключа без TTL,
  если клиент упал между командами (иначе такой ключ навсегда заблокировал бы клиента в этом окне);
* `EXPIRE … NX` (Redis 7) — TTL не продлевается каждым запросом;
* TTL = окно + 1 с — запас на расхождение часов клиентов;
* ограничение fixed window — на стыке окон клиент может сделать до 2×LIMIT запросов за 1 секунду
  (конец одного окна + начало следующего); если это важно, используют sliding window на sorted set или
  token bucket на Lua.

### 3.3. Нагрузка ([`redis/loadtest/ratelimit_load.py`](redis/loadtest/ratelimit_load.py))

Python asyncio + `redis-py` (hiredis), лимит **20 запросов / 1 с** на клиента, 20 секунд по умолчанию (на скриншоте — 15):

* 45 «нормальных» клиентов (`api-key-NN`) шлют ~10 rps каждый (пуассоновский поток) — ниже лимита;
* 5 ботов (`bot-NN`) держат по 10 запросов в полёте постоянно — тысячи rps.

```bash
cd redis
docker compose run --rm loadgen             # один генератор
bash scripts/live-stat.sh                   # что видно в Redis во время нагрузки
bash scripts/distributed.sh                 # 3 генератора одновременно + проверка глобального лимита
```

**Результат одного генератора (15 с):** 106 395 проверок (212 790 команд `INCR`+`EXPIRE`), ~6,7 тыс. проверок/с,
ошибок 0. Нормальные клиенты — разрешено 6 407 из 6 408 (1 отказ — случайный всплеск больше 20 запросов
за секунду у одного клиента, пуассоновский поток так иногда делает); боты — разрешено по 320 на бота, т.е.
20 в секунду × 16 окон, остальные ~19,7 тыс. на бота отклонены (92,5% всех проверок).
Ни в одном окне ни у одного клиента не больше 20 разрешённых запросов.

![load](docs/img/redis-2-load-report.png)

**Во время нагрузки:** Redis обрабатывает 20–27 тыс. ops/s, активных ключей ~100 (по одному на клиента в
текущем окне — старые окна удаляются по TTL, `expired_keys` растёт, `evicted_keys` = 0, память ~3 МБ).
У ботов счётчик окна ~1 160 (столько было попыток), у нормальных — 11–13. В `commandstats` видно, что каждая
проверка — это ровно `MULTI` + `INCR` + `EXPIRE` + `EXEC`.

![live](docs/img/redis-3-live-under-load.png)

**Три генератора одновременно** (`docker compose up --scale loadgen=3`) — имена клиентов одинаковые, то есть
они конкурируют за одни и те же счётчики, как несколько инстансов API за общим Redis. Каждый генератор
видит только свою часть разрешённых запросов, но в сумме по всем репликам: у ботов ровно 440 = 20 × 22 окна (по 817 + 726 + 657 у трёх реплик для 5 ботов),
а нормальные клиенты теперь шлют ~30 rps суммарно (3 × 10) и закономерно получают отказы.
`verify` складывает разрешённые запросы всех реплик по каждому окну: **ни одно окно не превысило 20** —
лимит глобальный благодаря атомарному `INCR` на стороне Redis.

![distributed](docs/img/redis-4-distributed-verify.png)

Пропускная способность здесь ограничена самим генератором на Python (один процесс, ~4–7 тыс. проверок/с),
а не Redis: `INCR` в `commandstats` — ~2 мкс на вызов.

---

## Скринкаст

[`docs/screencast.mp4`](docs/screencast.mp4) — запись реального экрана, 1920×1080: по очереди Hadoop
(сервисы, данные и блоки в HDFS, результат MapReduce и combiner, логи эксперимента с отказом DataNode),
ClickHouse (таблица, пользователь `analyst_ro`, запросы) и Redis (настройки, нагрузка на rate limiter,
проверка лимита). Все команды выполняются вживую на поднятых стендах, сверху каждого экрана — подпись,
что на нём видно. Эксперимент с DataNode в ролике показан по его логам (он идёт ~3,5 мин).
Записано скриптом [`scripts/capture/record-screencast.sh`](scripts/capture/record-screencast.sh).
