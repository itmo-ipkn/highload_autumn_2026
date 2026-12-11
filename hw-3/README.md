# HW-3. Hadoop, ClickHouse, Redis

Три независимые части в одном compose-проекте:

1. HDFS (NameNode + 3 DataNode) и YARN, файл событий 250 МБ, MapReduce-задача на Hadoop
   Streaming (Python) с combiner и без, отказ DataNode.
2. ClickHouse: таблица `events` на 10 млн строк, пользователь `analyst_ro` только на чтение
   с квотой, три аналитических запроса.
3. Redis: распределённая блокировка `SET NX PX` с fencing-токеном под нагрузкой.

## Запуск

```bash
cd hw-3
cp .env.example .env
docker compose up -d          # все три части; готово, когда hdfs-init завершился с кодом 0
./scripts/wait-ready.sh       # дождаться init и healthcheck всех сервисов

./scripts/part1.sh            # fsck, задача без combiner и с ним, проверка по манифесту
./scripts/part1-datanode.sh   # эксперимент с отказом DataNode (~6 мин)
./scripts/part2.sh            # запросы ClickHouse, права и квота analyst_ro
./scripts/part3.sh            # три прогона блокировки в Redis

docker compose --profile tools down -v
```

Сценарии пишут вывод в `results/`. Результаты прогона на стенде лежат в
[`results/`](results), скриншоты - в [`docs/img/`](docs/img).

Нужен Docker Compose 2.20 или новее (`include` в `compose.yaml`) и `jq` для сценариев.
Образ `apache/hadoop` есть только под amd64. Стек проверялся на ВМ 6 vCPU / 16 ГБ: целиком он
занимает около 9 ГБ (лимиты `mem_limit` в compose).

| Сервис | Порт на хосте | Что это |
| --- | --- | --- |
| `namenode` | 9870 | NameNode, веб-интерфейс HDFS |
| `datanode-1..3` | - | DataNode, у каждой свой volume |
| `resourcemanager` | 8088 | YARN ResourceManager, веб-интерфейс задач |
| `nodemanager` | - | YARN NodeManager, 4 ГБ и 4 vCPU под контейнеры задач |
| `hdfs-init` | - | генерирует файл событий и кладёт его в HDFS, завершается |
| `client` | - | клиент Hadoop: `docker compose exec client ...` |
| `clickhouse` | 8123, 9000 | `clickhouse/clickhouse-server:26.8.51.4`, initdb-скрипты |
| `redis` | 6379 | `redis:8.4.8`, AOF |
| `redis-load` | - | profile `tools`, нагрузочный скрипт: `docker compose run --rm redis-load lock` |

Порты публикуются на `127.0.0.1` (переопределяется `BIND_ADDR` в `.env`).

Проверки в CI (`.github/workflows/hw-3.yml`):

- ruff, shellcheck, hadolint, actionlint, `docker compose config` без предупреждений;
- pytest на Python 3.10 (как в образе Hadoop): mapper, reducer и генератор без Hadoop, разбор
  счётчиков и fsck, конфиги (`tests/test_config.py`: блок 32 МБ и репликация 3, лог Hadoop в
  stderr, bind-host YARN, память контейнеров, хеш пароля analyst_ro против `.env.example`,
  AOF и noeviction в Redis, версии образов, порты только на 127.0.0.1, лимиты памяти, healthcheck);
- блокировка против настоящего Redis (`tests/test_lock.py`);
- e2e: `part1.sh`, `part2.sh`, `part3.sh` на поднятых сервисах, у каждой части свой job. Сценарии
  сами проверяют результат: сверку с манифестом, fsck HEALTHY и реплики на трёх DataNode,
  эффект combiner, 10 000 000 строк и 10 920 строк q1, отказы analyst_ro, конфиг Redis и
  пароль, итог прогонов блокировки.

Полный прогон всех сценариев вместе с отказом DataNode - `.github/workflows/hw-3-stand.yml` на
self-hosted раннере.

## Часть 1. Hadoop и MapReduce

### Кластер

| Параметр | Значение | Почему |
| --- | --- | --- |
| образ | `apache/hadoop:3.4.3` | последняя 3.4.x, в образе есть Python 3.10 для Streaming |
| `dfs.replication` | 3 | по заданию; при трёх DataNode реплика есть на каждом узле |
| `dfs.blocksize` | 32 МБ | файл 250 МБ режется на 8 блоков, значит 8 map-задач: разбиение видно, вывод fsck помещается на экран, а 4 vCPU NodeManager не тратятся на лишние JVM, как было бы при 16 блоках по 16 МБ |
| `dfs.namenode.heartbeat.recheck-interval` | 30 с | DataNode считается мёртвым через `2 * 30 + 10 * 3 = 90 с`, по умолчанию 10,5 мин |
| YARN | ResourceManager + NodeManager | MapReduce без YARN работает только в local-режиме |

Конфиг - [`hadoop/hadoop.env`](hadoop/hadoop.env): `/opt/starter.sh` образа превращает переменные
`FILE.XML_key=value` в `etc/hadoop/*.xml`. Файл один на все контейнеры, включая клиентские:
`dfs.blocksize` и `dfs.replication` читает клиент, который пишет файл, а не NameNode. Без них
у `hdfs-init` файл лёг бы блоками по 128 МБ.

Что пришлось учесть:

- в образе нет `HADOOP_HOME`, и без `HADOOP_MAPRED_HOME` в `yarn.app.mapreduce.am.env` и
  `mapreduce.{map,reduce}.env` контейнеры YARN не находят `MRAppMaster`;
- адреса ResourceManager строятся от `hostname` и слушают только его IP: healthcheck на
  `localhost:8088` не проходил, нужен `yarn.resourcemanager.bind-host=0.0.0.0`;
- `log4j.properties` образа пишет консольный лог в **stdout** и не читает `HADOOP_ROOT_LOGGER`.
  `WARN` клиента при `hdfs dfs -cat` попадал прямо в данные: файл читался с лишними 4917 байтами
  на границе второго блока и с другим md5. Консоль перенаправлена в stderr тем же env-конфигом;
- служебные файлы задачи по умолчанию пишутся с репликацией 10 и висят в fsck как
  under-replicated: `mapreduce.client.submit.file.replication=3`;
- пустой именованный volume получает владельца каталога из образа, поэтому каталоги `/data/nn` и
  `/data/dn` создаются в [`hadoop/Dockerfile`](hadoop/Dockerfile) от пользователя `hadoop`.

### Данные

[`hadoop/gen_events.py`](hadoop/gen_events.py) пишет CSV
`event_id,user_id,type,produced_at,amount` прямо в `hdfs dfs -put -`, на диск контейнера ничего
не пишется. Генератор детерминированный (seed 42): 5 674 328 строк, 262 144 022 байта, типы
55 / 25 / 10 / 7 / 3 %, у `view` и `click` сумма 0, у остальных логнормальная. Около 0,2 % строк
испорчено ровно в одном поле (не то число полей, `event_id`, `user_id`, тип, время, сумма).
Ожидаемые итоги по типам и число битых строк по причинам генератор пишет в
`/data/events/_manifest.json`, по нему проверяется результат задачи.

`hdfs-init` ([`hadoop/init.sh`](hadoop/init.sh)) ждёт выхода из safe mode и **все три** DataNode
(иначе блоки с самого начала будут недореплицированы), пишет файл под временным именем и
переименовывает. В конце проверяет размер блока, репликацию и размер файла.

### fsck

```bash
docker compose exec client report.py fsck /data/events/events.csv
```

`report.py fsck` запускает `hdfs fsck <путь> -files -blocks -locations`, печатает его вывод как есть
и добавляет сводку: IP из `-locations` переведены в имена DataNode по `hdfs dfsadmin -report`.

![fsck](docs/img/1-fsck.png)

8 блоков: 7 по 32 МБ и последний 26 МБ, у каждого 3 живые реплики, по 8 реплик на каждой
DataNode. При трёх узлах и репликации 3 размещение вырожденное: копия каждого блока лежит на
каждом узле, различается только порядок (первым идёт ближайший к писавшему клиенту).

### MapReduce

[`mapper.py`](hadoop/mapreduce/mapper.py) проверяет строку и выдаёт `type<TAB>1<TAB>копейки`.
Битые строки пропускаются и считаются в счётчиках группы `HW3`: `BAD_LINES` и
`BAD_<ПРИЧИНА>`. Счётчики копятся в памяти и уходят в stderr строками
`reporter:counter:HW3,...` один раз в конце map-задачи. Сумма - в целых копейках, без float.

[`reducer.py`](hadoop/mapreduce/reducer.py) суммирует отсортированный вход. Он же combiner:
без `--final` выдаёт тот же формат, что mapper, с `--final` - сумму в рублях.

```bash
docker compose exec client run-job.sh no-combiner
docker compose exec client run-job.sh combiner
docker compose exec client report.py compare /tmp/job-no-combiner.log /tmp/job-combiner.log
```

Результат обеих задач совпадает с манифестом по каждому типу и по каждому счётчику битых строк
(`results/part1/2-check-*.txt`): 5 662 778 корректных событий, 11 550 битых.

![combiner](docs/img/1-combiner.png)

| Счётчик | без combiner | с combiner |
| --- | ---: | ---: |
| Map output records | 5 662 778 | 5 662 778 |
| Combine input records | 0 | 5 662 778 |
| Combine output records | 0 | 40 |
| Reduce input records | 5 662 778 | 40 |
| Map output materialized bytes / Reduce shuffle bytes | 73 104 745 | 968 |
| Spilled Records | 11 325 556 | 80 |

Map output records одинаковый: mapper один и тот же и выдаёт запись на каждое событие. Combiner
работает внутри map-задачи на каждом сбросе буфера на диск и сворачивает записи с одним ключом.
У каждой из 8 map-задач всего 5 ключей, буфер (100 МБ) сбрасывается один раз, поэтому на выходе
`8 * 5 = 40` записей - столько и пришло в reduce, в 141 569 раз меньше. Shuffle сократился с
73 МБ до 968 байт, Spilled Records - с двух записей на событие (сброс в map и слияние в reduce) до
80. Время почти не изменилось (32 и 29 с): на 250 МБ и одной машине задачу ограничивает запуск
JVM и Python, а не сеть. Combiner допустим, потому что сумма и счёт ассоциативны и коммутативны,
и потому что вход и выход combiner в одном формате: Hadoop вправе запустить его 0, 1 или
несколько раз.

### Отказ DataNode

```bash
./scripts/part1-datanode.sh   # хронология - results/part1/3-timeline.txt
```

#### Гипотеза

После `docker compose stop datanode-3` NameNode ещё около 90 с (2 recheck + 10 heartbeat)
будет считать узел живым, и fsck будет показывать HEALTHY. Чтение в это время работает, но
клиент сначала попробует мёртвый узел для тех блоков, где он стоит первым, получит ошибку
соединения и перейдёт на другую реплику. Когда узел признан мёртвым, fsck покажет 8 из 8 блоков
under-replicated с двумя живыми репликами. Дореплицировать некуда: свободного третьего узла нет,
состояние сохранится до возврата узла. Чтение и задача MapReduce отработают на двух репликах,
результат задачи не изменится, а её выход сам окажется under-replicated. После возврата узла с
теми же данными копировать ничего не нужно: block report вернёт реплики за секунды. Если вернуть
узел с пустым диском, NameNode скопирует на него все недостающие реплики.

#### Что получилось

![datanode failure](docs/img/1-datanode.png)

| Момент | Что видно |
| --- | --- |
| сразу после стопа | живых 3, under-replicated 0, fsck HEALTHY, все 8 блоков с 3 «живыми» репликами |
| чтение файла | в прогоне из `results/` - 1 с, без предупреждений. В других прогонах на стенде - до 40 с: в логе клиента `Failed to connect to /172.18.0.6:9866 ... add to deadNodes and continue` по одному блоку - клиент ждал соединения с остановленным узлом, потом дочитал с другой реплики и больше этот узел не трогал. После переноса лога клиента в stderr md5 совпадает при любом исходе |
| +88 с | `NumLiveDataNodes` = 2 |
| +122 с | under-replicated 17 (8 блоков файла + выходы задач и служебные файлы), 8 из 8 блоков файла с 2 живыми репликами, Status HEALTHY |
| чтение | 1 с, md5 совпадает, предупреждений нет: мёртвый узел клиенту уже не выдают |
| задача MapReduce | отработала, результат и счётчики совпали с манифестом; её выход - 1 блок, under-replicated 100 % |
| возврат с данными | живой через 3 с, under-replicated 0 ещё через 4 с |
| возврат с пустым диском | 21 недостающая реплика скопирована за 26 с |

#### Вывод

Гипотеза подтвердилась в главном: при потере одной DataNode из трёх данные доступны, чтение и
MapReduce работают, файл помечается under-replicated и не восстанавливается, пока узел не
вернётся. Возврат с прежним диском закрывается block report, без копирования; на пустой узел
NameNode скопировал 21 реплику за 26 с.

Чего не ждал:

- чтение сразу после стопа то занимало до 40 с, то 1 с. Реплики блока NameNode отдаёт по
  расстоянию до клиента, а при равном расстоянии (одна стойка) - в случайном порядке. Если
  остановленный узел оказался первым хотя бы для одного блока, клиент ждёт таймаут соединения с
  исчезнувшим IP контейнера, а не получает мгновенный отказ. Вероятность обойтись без этого на
  8 блоках - (2/3)^8, около 4 %. Пока NameNode считает узел живым, эту цену платит каждый новый
  клиент;
- `NumLiveDataNodes` в JMX падает сразу по таймауту heartbeat (+88 с), а блоки встают в очередь
  репликации только при следующей проверке мёртвых узлов (+122 с, до 30 с позже). Сначала скрипт
  ждал по числу живых узлов и в последней фазе удалял volume раньше, чем NameNode начинал
  копирование;
- Status у fsck остаётся HEALTHY при 100 % under-replicated: HEALTHY означает «нет потерянных и
  повреждённых блоков», а не «все реплики на месте».

## Часть 2. ClickHouse

Образ `clickhouse/clickhouse-server:26.8.51.4` (LTS), volume `ch-data` на `/var/lib/clickhouse`,
порты 8123 и 9000. Скрипты из [`clickhouse/initdb/`](clickhouse/initdb) монтируются в
`/docker-entrypoint-initdb.d` и выполняются по порядку `01_`, `02_`, `03_` только при пустом
каталоге данных. Если init упадёт на середине, каталог уже не пустой и при перезапуске init не
повторится, поэтому healthcheck проверяет не ping, а результат: 10 000 000 строк в `events` и
наличие `analyst_ro`. Пересоздать - `docker compose down -v`.

### Схема - [`01_schema.sql`](clickhouse/initdb/01_schema.sql)

| | Выбор | Почему |
| --- | --- | --- |
| `PARTITION BY` | `toYYYYMM(event_time)` | 3 партиции по 3,3-3,4 млн строк на 3 месяца; старые месяцы удаляются `DROP PARTITION`, запросы за период отсекают лишние месяцы |
| `ORDER BY` | `(event_type, user_id, event_time)` | первым - столбец с 5 значениями: запросы по одному типу читают только его диапазон. Для q2 первичный ключ оставил 95 гранул из 1222 (7,8 %, `EXPLAIN indexes = 1` в `results/part2/2-q2.txt`). Затем `user_id` - внутри типа события пользователя лежат рядом, агрегация по нему идёт в порядке ключа. `event_time` - диапазоны времени внутри пользователя |

### Пользователи - [`02_users.sql`](clickhouse/initdb/02_users.sql)

- `analyst_ro`: `IDENTIFIED WITH sha256_hash BY '...' SALT '...'`, в `system.users` -
  `sha256_password`. В репозитории только хеш, сам пароль - в `.env`;
- профиль `analyst_ro_profile`: `readonly = 1`, `max_memory_usage = 2000000000`,
  `max_execution_time = 30`;
- квота `analyst_ro_quota`: `FOR INTERVAL 1 hour MAX queries = 100`;
- `GRANT SELECT ON default.events` - и только это;
- `default`: пароль из `CLICKHOUSE_PASSWORD`. Для `CREATE USER` ему нужен
  `CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1`, иначе `02_users.sql` падает с ACCESS_DENIED.
  Entrypoint образа кладёт этот пароль в `users.d` открытым текстом (`plaintext_password`), для
  `default` это компромисс ради простого `.env`.

### Данные - [`03_seed.sql`](clickhouse/initdb/03_seed.sql)

`INSERT ... SELECT ... FROM numbers(10000000)`:

- время равномерно на 2026-09-01 .. 2026-11-30;
- типы с весами 55 / 25 / 10 / 7 / 3 % через `multiIf` по `rand(2)`;
- `user_id` 1..100 000 как квадрат равномерного: у малых id событий больше, топ-10 выразительный;
- `amount` - `randLogNormal(3.7, 0.9)`, медиана ~40, у `view` и `click` 0.

Одинаковые вызовы `rand()` в одном запросе ClickHouse вычисляет один раз, поэтому у каждого свой
аргумент. Тип выбирается во внутреннем запросе, сумма считается уже от выбранного типа. Float в
Decimal переводится через целые копейки: прямое приведение отбрасывает, а не округляет.

### Запросы

Запросы - [`clickhouse/queries/`](clickhouse/queries), выполняются от `analyst_ro`.

**q1. События по типу и часу** - 10 920 строк (2184 часа * 5 типов), каждая выполняется за
десятки миллисекунд. На скриншоте первые строки и та же выборка сводной таблицей по часам.

![q1](docs/img/2-q1.png)

**q2. Топ-10 пользователей по сумме purchase.** В топе малые `user_id` - следствие
распределения пользователей. Читаются только гранулы `purchase`.

![q2](docs/img/2-q2.png)

**q3. Квантили amount по странам.** Без фильтра медиана во всех странах 0: 80 % строк - `view` и
`click` с нулевой суммой. Поэтому считаем по `amount > 0`: медиана около 40, p90 125-131,
p99 320-336 - распределение у стран одинаковое, так и генерировали. `quantiles`
приблизительный (reservoir sampling на 8192 значения), рядом для сравнения `quantilesExact`:
расхождение до 3 %, больше всего на p99, где в выборку попадает мало значений хвоста.

![q3](docs/img/2-q3.png)

### Права и квота

`results/part2/4-access.txt`: INSERT и `CREATE TEMPORARY TABLE` от `analyst_ro` -
`ACCESS_DENIED` (кроме SELECT на `events` прав нет, и права проверяются раньше readonly),
смена настройки в запросе `SETTINGS max_execution_time = 300` - `READONLY` от профиля, `default`
без пароля - `AUTHENTICATION_FAILED`, 101-й запрос за час - `QUOTA_EXCEEDED`. Запрос без таблицы
(`SELECT 1`) в квоту `queries` не засчитывается, поэтому квота проверяется запросами к `events`.

![access](docs/img/2-access.png)

## Часть 3. Redis

[`redis/redis.conf`](redis/redis.conf):

| Параметр | Значение |
| --- | --- |
| `appendonly` | `yes`, `appendfsync everysec` - при падении теряется не больше ~1 с записей |
| `save` | `""` - долговечность даёт AOF, снимки по расписанию не нужны |
| `maxmemory` | `256mb` |
| `maxmemory-policy` | `noeviction` |

**Почему `noeviction`.** В Redis лежат ключ блокировки и счётчик fencing-токенов. Вытеснить
ключ блокировки - значит отдать лок второму владельцу, пока первый ещё работает; потерять
счётчик - начать токены заново и сломать fencing. Любая политика `allkeys-*` может выбрать эти
ключи, `volatile-*` - ключ блокировки, у которого всегда есть TTL. При `noeviction` нехватка
памяти превращается в явную ошибку OOM на записи: захватить лок не получится, но и два владельца
не появятся. Ключи блокировок короткоживущие (PX), памяти им вытеснение не нужно.

### Блокировка

[`redis/load/lock_load.py`](redis/load/lock_load.py):

- захват - Lua-скрипт: `SET lock owner NX PX ttl` и, если получилось, `INCR fence` атомарно.
  Токен растёт с каждым захватом;
- освобождение - Lua: `DEL`, только если в ключе ещё наш `owner`. Простой `DEL` после истечения
  TTL снял бы чужой лок;
- хранилище - hash `value` + `token`: запись с токеном меньше последнего принятого отклоняется
  (fencing, как в DDIA, глава 8).

Каждый прогон - `asyncio`, 50 воркеров по 200 критических секций (read-modify-write общего
счётчика).

**Без блокировки** (`nolock`): из 10 000 инкрементов дошло 323, потеряно 96,8 %. Все 50 воркеров
читают одно и то же значение и записывают одно и то же +1.

![nolock](docs/img/3-nolock.png)

**С блокировкой** (`lock`): итог ровно 10 000, отклонённых записей 0, истёкших локов 0, 550
критических секций в секунду, ожидание лока p50 60 мс, p99 408 мс. Цена спин-блокировки: 97 %
попыток `SET NX` упираются в занятый лок, на 10 000 секций - 369 тыс. попыток и 818 тыс. команд
Redis. Redis при этом держит около 47 тыс. ops/s и 1,6 МБ памяти.

![lock](docs/img/3-lock.png)

**Пауза владельца дольше TTL** (`pause`): A берёт лок с TTL 500 мс и «засыпает» на 1500 мс, как
при stop-the-world GC. Через 501 мс лок забирает B с токеном 2 и пишет. A просыпается и пишет со
старым токеном 1: в обычный ключ запись проходит и затирает B, в хранилище с fencing - отклонена.
Снять лок A тоже не может: он уже не его.

![pause](docs/img/3-pause.png)

`failed_calls=3` у `EVALSHA` в `INFO commandstats` - первые вызовы трёх Lua-скриптов: Redis
отвечает `NOSCRIPT`, redis-py загружает скрипт и повторяет вызов.

### Вывод

`SET NX PX` даёт взаимное исключение, пока владелец укладывается в TTL: под нагрузкой 50 воркеров
ни одного потерянного обновления. Но TTL не защищает от паузы владельца: после истечения лока два
процесса считают себя владельцами, и спасает только проверка токена на стороне хранилища. Простая
спин-блокировка с короткой паузой тратит большую часть команд Redis на неудачные попытки: при
высокой конкуренции лучше экспоненциальная пауза или очередь ожидающих.

## Структура

```text
hw-3/
  compose.yaml           три части через include
  hadoop/                образ, конфиг, генератор, init, mapper/reducer, report.py, run-job.sh
  clickhouse/            initdb/01-03, queries/q1-q3
  redis/                 redis.conf, load/ - нагрузочный скрипт
  scripts/               сценарии частей и ожидание готовности
  tests/                 pytest: MapReduce без Hadoop, разбор счётчиков, конфиги, блокировка
  results/               вывод сценариев с прогона на стенде
  docs/img/              скриншоты
```
