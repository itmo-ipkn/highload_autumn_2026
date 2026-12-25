# Домашняя работа 3. Большие данные и NoSQL

HDFS с MapReduce-задачей, ClickHouse и Redis. Код на Go.

## Запуск

```bash
cp .env.example .env
docker compose up -d
```

Образ `apache/hadoop` собран только под amd64, на ARM он работает через эмуляцию. Данные готовы, когда `init-hdfs` завершился, а `clickhouse` стал healthy:

```bash
docker compose ps -a
```

`docker compose down -v` останавливает стек и удаляет данные.

| Порт | Сервис |
|------|--------|
| 9870 | NameNode |
| 8088 | YARN ResourceManager |
| 8123, 9000 | ClickHouse, HTTP и native |

## Часть 1. Hadoop и MapReduce

Один NameNode, три DataNode, задачи запускает YARN (ResourceManager и NodeManager). `dfs.replication=3`, `dfs.blocksize=32m`.

`init-hdfs` ждет три живых DataNode, создает каталоги, генерирует `events.csv` (3,5 млн строк, 249 МБ, около 0,1% битых строк) и загружает его в `/data`.

### Блоки и реплики

```bash
docker compose exec namenode hdfs fsck /data/events.csv -files -blocks -locations
```

Файл разбился на 8 блоков: семь по 32 МБ и последний на 13 МБ. У каждого блока три реплики, по одной на каждом DataNode.

![fsck: блоки и реплики](screenshots/hadoop-1-fsck.png)

### Задача и combiner

Задача написана для Hadoop Streaming (`cmd/mapreduce`). Mapper выдает `type, 1, amount`, reducer складывает количество и сумму. Битые строки пропускаются и попадают в счетчик `Events: Malformed records`. Reducer принимает и выдает записи одного формата, а сложение ассоциативно и коммутативно, поэтому он же используется как combiner. Суммы считаются в копейках, чтобы не накапливать ошибку округления.

```bash
docker compose run --rm mapreduce combiner
docker compose run --rm mapreduce no-combiner
```

| Счетчик | С combiner | Без combiner |
|---|---|---|
| Map input records | 3 500 000 | 3 500 000 |
| Malformed records | 3 506 | 3 506 |
| Map output records | 3 496 494 | 3 496 494 |
| Reduce input records | 40 | 3 496 494 |
| Reduce shuffle bytes | 1 012 | 53 214 178 |

Mapper в обоих случаях выдает одинаковое число записей. Combiner сворачивает их на стороне mapper: от каждого из 8 mapper остается по одной записи на 5 типов событий, то есть 40. Без него все записи передаются по сети в reducer. Результат одинаковый.

![Счетчики с combiner и без него](screenshots/hadoop-2-combiner.png)

### Остановка DataNode

**Гипотеза.** Первую минуту отчет `fsck` не изменится: NameNode считает узел живым, пока не истечет таймаут heartbeat. Затем все 8 блоков станут under-replicated (2 реплики из 3), но статус останется `HEALTHY`, потому что у каждого блока есть хотя бы одна живая реплика. Восстановить третью реплику будет негде: живых узлов только два, и на каждом уже есть копия. Чтение файла и MapReduce-задача продолжат работать на оставшихся репликах, а результат задачи тоже запишется с двумя репликами. После возврата узла репликация восстановится без копирования файла, так как его блоки остались на диске.

```bash
docker compose stop datanode-3
docker compose exec namenode hdfs fsck /data/events.csv
docker compose run --rm mapreduce combiner
docker compose start datanode-3
```

По умолчанию NameNode объявляет узел мертвым через 10,5 минут. Для эксперимента `dfs.namenode.heartbeat.recheck-interval` уменьшен до 15 секунд, это дает таймаут 60 секунд.

**Результат.** Гипотеза подтвердилась.

| | До остановки | Через минуту после | После возврата |
|---|---|---|---|
| Status | HEALTHY | HEALTHY | HEALTHY |
| Number of data-nodes | 3 | 2 | 3 |
| Under-replicated blocks | 0 | 8 (100%) | 0 |
| Average block replication | 3.0 | 2.0 | 3.0 |

Сразу после остановки `fsck` показывал прежний отчет. С двумя узлами файл прочитался полностью и совпал с исходным, задача завершилась с тем же результатом, ее выходной файл записался с двумя репликами. После запуска `datanode-3` репликация восстановилась за несколько секунд.

![Остановка и возврат DataNode](screenshots/hadoop-3-datanode-stop.png)

## Часть 2. ClickHouse

- `01_schema.sql` – таблица `events`. Партиции по месяцам: данные за три месяца попадают в три партиции, старые можно удалять целиком. `ORDER BY (event_type, event_time)`: сначала столбец с малым числом значений, по которому фильтруют запросы, затем время.
- `02_users.sql` – пользователь `analyst_ro`: `readonly = 1`, 2 ГБ памяти, 30 секунд на запрос, 100 запросов в час. В репозитории хранится только sha256-хеш, пароль для локального запуска – `analyst_password`.
- `03_seed.sql` – 10 000 000 строк за сентябрь–ноябрь 2026. `amount` распределен логнормально, для `view` и `click` равен 0.

Пароль `default` задается в `.env`. Запросы лежат в `clickhouse/queries` и выполняются от имени `analyst_ro`:

```bash
docker compose exec clickhouse clickhouse-client --user analyst_ro --password analyst_password --format PrettyCompact --queries-file /queries/01_events_by_hour.sql
docker compose exec clickhouse clickhouse-client --user analyst_ro --password analyst_password --format PrettyCompact --queries-file /queries/02_top_users.sql
docker compose exec clickhouse clickhouse-client --user analyst_ro --password analyst_password --format PrettyCompact --queries-file /queries/03_amount_quantiles.sql
```

Вывод первого запроса ограничен 20 строками, всего их 10 920. В третьем запросе события с нулевой суммой исключены, иначе медиана везде была бы равна 0.

![События по часам и типам](screenshots/clickhouse-1-events-by-hour.png)

![Топ пользователей](screenshots/clickhouse-2-top-users.png)

![Квантили суммы по странам](screenshots/clickhouse-3-amount-quantiles.png)

## Часть 3. Redis

Включен AOF (`appendonly yes`, `appendfsync everysec`), `maxmemory 64mb`, `maxmemory-policy volatile-ttl`.

Реализован rate limiter на `INCR` + `EXPIRE` с фиксированным окном: ключ `ratelimit:<клиент>:<номер окна>`, 100 запросов за 10 секунд. Обе команды выполняются в одном Lua-скрипте, чтобы ключ не остался без TTL, если клиент упадет между ними.

Почему `volatile-ttl`: у всех ключей лимитера есть TTL, и при нехватке памяти первыми удаляются те, чье окно закончится раньше всего. Потеря такого счетчика сбрасывает лимит лишь на остаток окна. С `noeviction` запись начала бы завершаться ошибкой, и лимитер перестал бы работать для всех, а LRU/LFU могли бы удалить счетчик только что начавшегося окна.

```bash
docker compose run --rm ratelimit
docker compose exec redis redis-cli --stat
docker compose exec redis redis-cli --scan --pattern 'ratelimit:*'
```

Шесть клиентов в течение трех окон отправляют 24 540 запросов. Обычные клиенты укладываются в лимит, у остальных в каждом окне проходит ровно 100 запросов.

![Нагрузка на Redis](screenshots/redis-1-stat.png)

![Пропущенные и отклоненные запросы](screenshots/redis-2-ratelimit.png)

![Настройки и счетчики Redis](screenshots/redis-3-info.png)
