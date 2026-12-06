# bigdata-lab

ДЗ №3 по курсу «Высоконагруженные системы». В лабораторной используются HDFS и MapReduce, ClickHouse и Redis.

## Запуск

Нужны Docker и Docker Compose. Выполните из корня репозитория:

```sh
cd bigdata-lab
docker-compose up -d --build
docker-compose logs -f hdfs-init
```

Когда в логах появится размер файла и число копий, закройте просмотр через `Ctrl+C`. Проверьте, что `hdfs-init` завершился с кодом `0`:

```sh
docker-compose ps -a
```

Веб-интерфейс NameNode: http://localhost:9870.

## Данные

Kotlin-генератор создаёт CSV без заголовка размером около 250 МиБ. Порядок полей: `event_id,user_id,type,produced_at,amount`.
Типы событий: `purchase`, `refund`, `transfer`. В каждой тысячной строке оставлены только два поля, чтобы проверить счётчик битых строк в MapReduce.
Начальное значение генератора задаётся через `GENERATOR_SEED`, по умолчанию `100`.

Выбран блок 32 МиБ: файл разбивается на восемь блоков, их расположение удобно проверить через `fsck`. Для каждого блока задано три копии.
`hdfs-init` автоматически генерирует и загружает `/input/events.csv`, затем дожидается трёх копий каждого блока. При повторном запуске существующий файл сохраняется.

## Размещение блоков

Проверьте блоки файла и расположение реплик:

```sh
docker-compose exec namenode hdfs fsck /input/events.csv -files -blocks -locations
```

Ожидаются статус `HEALTHY`, восемь блоков и `Live_repl=3` у каждого блока.

<a href="hdfs-blocks.png"><img src="hdfs-blocks.png" width="820" alt="Блоки и расположение реплик events.csv"></a>

## MapReduce

Выполните из `bigdata-lab`:

```sh
./mapreduce /input/events.csv /output/events
docker-compose exec namenode hdfs dfs -cat /output/events/part-r-00000
```

Каталог результата должен отсутствовать перед запуском. Для повторного прогона укажите другой выходной путь.

Java-задача считает количество событий и сумму `amount` по типам. Формат результата: `type`, количество, сумма, разделённые табуляцией.
Суммы складываются через `BigDecimal`. Строки с неверным числом полей, пустыми полями или некорректной суммой пропускаются и учитываются в пользовательском Counter `BAD_ROWS`.

MapReduce выполняется в локальном режиме внутри клиентского контейнера. Вход и результат хранятся в HDFS.

### Сравнение с combiner

Оба прогона были выполнены на `/input/events.csv`. Прогон без combiner был сделан до его подключения, на коммите `8bf0ffc`. В текущей версии combiner включён.

```sh
./mapreduce /input/events.csv /output/events-combined
```

| Счётчик | Без combiner | С combiner |
| --- | ---: | ---: |
| Map output records | 5 251 794 | 5 251 794 |
| Reduce input records | 5 251 794 | 24 |
| BAD_ROWS | 5 257 | 5 257 |

`Map output records` считает записи, выданные Mapper до combiner, поэтому его значение не изменилось. Без combiner все эти записи поступили в Reducer. С combiner количество и сумма предварительно складывались по типу события у каждой Map-задачи.

В этом прогоне combiner оставил по три записи от каждой из восьми Map-задач — по одной на тип события. Поэтому `Reduce input records` уменьшился до `8 × 3 = 24`. Итоговые количества и суммы совпали.

<a href="mapreduce-with-combiner.png"><img src="mapreduce-with-combiner.png" width="700" alt="Счётчики MapReduce с combiner"></a>

<details>
<summary>Как повторить прогон без combiner</summary>

Оставьте текущий стенд HDFS запущенным. Из `bigdata-lab` создайте отдельную рабочую копию на коммите `8bf0ffc`, соберите образ и запустите задачу на том же файле:

```sh
git worktree add --detach ../../hw3-without-combiner 8bf0ffc &&
(
  cd ../../hw3-without-combiner/bigdata-lab &&
  docker-compose build hdfs-init &&
  ./mapreduce /input/events.csv /output/events-without-combiner
)
```

Обе версии используют один тег образа `bigdata-lab-init:local`. Из текущей папки `bigdata-lab` пересоберите образ с combiner и удалите временную рабочую копию:

```sh
docker-compose build hdfs-init
git worktree remove ../../hw3-without-combiner
```

</details>

## Остановка DataNode

Гипотеза перед экспериментом с `/input/events.csv`:

При одном остановленном DataNode чтение файла и запуск задачи должно продолжится, а under-replicated blocks, полагаю, будет равен 8, т.к. у нас 8 блоков на трех DataNodes и dfs.replication=3.

После возвращения DataNode under-replicated blocks будет 0.

### Остановка и проверка реплик

```sh
docker-compose stop datanode3
docker-compose ps -a datanode3
docker-compose exec namenode hdfs fsck /input/events.csv -files -blocks -locations
```

Проверка `fsck` повторялась до появления `Under-replicated blocks: 8`, `Live_repl=2` у всех восьми блоков и `Missing blocks=0`.

<a href="hdfs-under-replicated.png"><img src="hdfs-under-replicated.png" width="820" alt="Восемь блоков с недостаточной репликацией"></a>

### Чтение файла и запуск задачи

Полное чтение файла было проверено при остановленном `datanode3`:

```sh
docker-compose exec -T namenode hdfs dfs -cat /input/events.csv > /dev/null
echo $?
```

Команда завершилась с кодом `0`.

Затем была запущена задача с новым выходным каталогом:

```sh
./mapreduce /input/events.csv /output/events-two-nodes
docker-compose exec -T namenode hdfs dfs -cat /output/events-two-nodes/part-r-00000
```

Условие завершения задачи: сообщение `completed successfully`. Счётчик `Map input records` составил `5 257 051`, на выходе было три записи. Количество и сумма по каждому типу совпали с результатом при трёх работающих DataNode.

### Возвращение DataNode

```sh
docker-compose start datanode3
docker-compose exec namenode hdfs fsck /input/events.csv -files -blocks -locations
```

Проверка повторялась до появления трёх DataNode, `Live_repl=3` у всех восьми блоков, `Under-replicated blocks=0` и `Missing blocks=0`.

### Вывод

Гипотеза подтвердилась: при остановке одного DataNode чтение файла и задача продолжили работать, результат не изменился. После возвращения узла восстановились три копии каждого блока и `Under-replicated blocks=0`.

Изменение отчёта после остановки появилось с задержкой: потребовалось время на обнаружение отказа по heartbeat и фоновое обновление учёта реплик.

## ClickHouse

Используется образ `clickhouse/clickhouse-server:26.8.52.10`. Данные хранятся в именованном томе `clickhouse-data`, подключённом к `/var/lib/clickhouse`.
Порт `8123` используется для HTTP-запросов, `9000` — для подключения клиента по родному протоколу ClickHouse. Оба порта доступны с этого компьютера.
Пользователь — `default`. Значение `CLICKHOUSE_PASSWORD` берётся из окружения или `.env` рядом с Compose. Если переменная не задана либо пуста, используется `clickhouse`. Файл `.env` необязателен и исключён из Git.

Выполните из `bigdata-lab`:

```sh
docker-compose up -d --wait clickhouse
docker-compose ps clickhouse
```

Условие готовности — статус `healthy`: сервер успешно выполнил `SELECT 1`.

Проверьте версию через клиент внутри контейнера. Он использует переменную `CLICKHOUSE_PASSWORD`:

```sh
docker-compose exec -T clickhouse clickhouse-client --user default --query "SELECT version()"
```

Ожидаемый результат — `26.8.52.10`. Для проверки через HTTP выполните с компьютера:

```sh
curl --fail --user default --data-binary 'SELECT 1' http://localhost:8123/
```

Введите пароль по запросу. Ожидаемый результат — `1`.

SQL-файлы из `clickhouse/init` выполняются при старте контейнера. После добавления или изменения скриптов пересоздайте контейнер с сохранением тома:

```sh
docker-compose up -d --force-recreate --wait clickhouse
```

Команды `CREATE … IF NOT EXISTS` сохраняют определения уже созданных таблицы, пользователя, профиля и квоты. Чтобы изменить их в существующей базе, выполните соответствующие команды `ALTER`.

### Таблица events

Таблица `default.events` автоматически создаётся из `clickhouse/init/01_schema.sql`.

`PARTITION BY toYYYYMM(event_time)` разделяет данные по месяцам для удобства управления ими. `ORDER BY (event_type, event_time)` сортирует каждую порцию данных сначала по типу события, затем по времени. События одного типа оказываются рядом, что помогает отбирать покупки по `event_type = 'purchase'`.

Проверьте схему таблицы:

```sh
docker-compose exec -T clickhouse clickhouse-client --user default --query "SHOW CREATE TABLE default.events FORMAT TSVRaw"
```

### Пользователь analyst_ro

`clickhouse/init/02_users.sql` создаёт пользователя `analyst_ro` с паролем `analyst`. В SQL хранится SHA-256-хеш пароля. Пользователю разрешён только `SELECT` из `default.events`.

Профиль `analyst_profile` задаёт `readonly=1`, до `2 000 000 000` байт памяти (2 ГБ) и до 30 секунд на запрос. Квота `analyst_quota` ограничивает число запросов до 100 на часовой интервал.

Проверьте чтение от имени `analyst_ro`:

```sh
docker-compose exec -T clickhouse clickhouse-client --user analyst_ro --password analyst --query "SELECT count() FROM default.events"
```

Изменение данных и повышение лимитов этому пользователю запрещены.

### Наполнение

`clickhouse/init/03_seed.sql` добавляет 10 миллионов событий через `INSERT ... SELECT ... FROM numbers(10000000)`. Повторная вставка пропускается, если в таблице уже не меньше 10 миллионов строк.

Время распределено с 1 сентября по 30 ноября 2026 года, `user_id` — от `1` до `100000`, страны — `RU`, `US`, `DE`, `FR`, `CN`.
Ожидаемые доли типов: `view` — 60%, `click` — 25%, `add_to_cart` — 10%, `purchase` — 4%, `refund` — 1%.
Для `view` и `click` сумма равна нулю. Для остальных типов перемножаются два случайных целых числа от 1 до 1000, затем результат делится на 100. Это даёт неравномерные суммы от `0.01` до `10000.00`.

Проверьте количество строк и границы периода:

```sh
docker-compose exec -T clickhouse clickhouse-client --user analyst_ro --password analyst --query "SELECT count(), min(event_time), max(event_time) FROM default.events"
```

### Аналитические запросы

В `clickhouse/queries.sql` находятся три запроса: число событий по типу и часу, топ-10 пользователей по сумме покупок и перцентили `amount` по странам.

Выполните из `bigdata-lab`:

```sh
docker-compose exec -T clickhouse clickhouse-client \
  --user analyst_ro --password analyst \
  --multiquery --echo --time --format PrettyCompact < clickhouse/queries.sql
```

`--echo` выводит текст каждого запроса, `--time` — время его выполнения в секундах по измерению клиента. В первом запросе `LIMIT 15` сокращает вывод для скриншота.

Массив `amount_quantiles` содержит p50, p90 и p99 в этом порядке. Функция [quantiles](https://clickhouse.com/docs/reference/functions/aggregate-functions/quantiles) возвращает приближённые значения, которые могут различаться между запусками. Нулевой p50 ожидаем: около 85% событий — это `view` и `click` с нулевой суммой.

Скриншоты запросов и результатов на 10 миллионах событий:

<a href="clickhouse-events-by-hour.png"><img src="clickhouse-events-by-hour.png" width="620" alt="Число событий по типу и часу"></a>

<a href="clickhouse-top-buyers.png"><img src="clickhouse-top-buyers.png" width="520" alt="Топ-10 пользователей по сумме покупок"></a>

<a href="clickhouse-amount-quantiles.png"><img src="clickhouse-amount-quantiles.png" width="620" alt="Перцентили суммы по странам"></a>

В показанном прогоне на таблице из 10 миллионов событий каждый из трёх агрегирующих запросов выполнился менее чем за 0.2 секунды по измерению клиента.

Можно предположить, что в построчной БД такие запросы, вероятно, выполнялись бы дольше.

## Redis

Используется образ `redis:7.4.12-alpine`. Redis доступен в сети Compose по адресу `redis:6379`. Каталог `/data` подключён к именованному тому `redis-data`.

`appendonly yes` включает AOF — журнал изменений для восстановления состояния. `appendfsync everysec` задаёт сброс журнала на устойчивое хранилище примерно раз в секунду. При аварии возможна потеря примерно последней секунды изменений.

Для лимитера выбраны `maxmemory 64mb` (64 МиБ) и `maxmemory-policy noeviction`. Если ключи будут вытесняться, то счетчик запросов может сброситься.

Выполните из `bigdata-lab`:

```sh
docker-compose up -d --wait redis
docker-compose exec -T redis redis-cli PING
docker-compose exec -T redis redis-cli CONFIG GET appendonly appendfsync maxmemory maxmemory-policy
```

Ожидаются `PONG`, `appendonly=yes`, `appendfsync=everysec`, `maxmemory=67108864` и `maxmemory-policy=noeviction`. `maxmemory` выводится в байтах.

### Счётчик запросов

[Lua-скрипт](redis/src/main/resources/rate-limit.lua) увеличивает счётчик пользователя через `INCR` и возвращает его новое значение. Первый запрос открывает окно на одну секунду через `EXPIRE`. Следующие запросы увеличивают счётчик, сохраняя исходный срок жизни. Обе команды выполняются на сервере Redis за один вызов.

Проверьте счётчик из `bigdata-lab`:

```sh
docker-compose exec -T redis redis-cli EVAL "$(cat redis/src/main/resources/rate-limit.lua)" 1 ratelimit:demo
```

Для нового ключа результат равен `1`. При повторном вызове в том же окне он увеличивается. После истечения окна следующий вызов снова вернёт `1`.

### Прогон под нагрузкой

Kotlin-клиент запускает по одной корутине на пользователя. Каждая отправляет попытки по очереди, вызывая Lua-скрипт через `EVAL`. Если счётчик превышает лимит, попытка учитывается как отклонённая. Каждый прогон использует свой набор ключей.

Для первого запуска выполните из `bigdata-lab`:

```sh
docker-compose run --rm --build redis-load
```

Docker собирает Kotlin-клиент, а Compose дожидается готовности Redis и запускает прогон в отдельном контейнере. Для следующих прогонов достаточно `docker-compose run --rm redis-load`. При обычном `docker-compose up` нагрузка не запускается.

Настройки можно переопределить через `docker-compose run -e`.

| Переменная | По умолчанию | Назначение |
| --- | --- | --- |
| `REDIS_URL` | `redis://redis:6379` | Адрес Redis для контейнера `redis-load` |
| `REQUEST_LIMIT` | `10` | Лимит попыток на пользователя за секундное окно |
| `USER_COUNT` | `200` | Число пользователей |
| `MAX_CONCURRENT_USERS` | `6` | Сколько пользователей может отправлять запросы одновременно |
| `ATTEMPTS_PER_USER` | `30` | Число попыток на пользователя |
| `PROGRESS_EVERY` | `50` | Период вывода прогресса в завершившихся пользователях |

```sh
docker-compose run --rm -e USER_COUNT=100 -e MAX_CONCURRENT_USERS=4 redis-load
```

С настройками по умолчанию получается 6000 попыток. Если все 30 попыток каждого пользователя укладываются в его секундное окно, ожидаются 2000 разрешённых и 4000 отклонённых. Вывод содержит примеры по отдельным пользователям, прогресс и общий итог. Метки времени показывают миллисекунды с начала прогона.

Результаты трёх прогонов в Docker Compose.

1. При лимите 10 из 6000 попыток было разрешено 2000 и отклонено 4000. Команда `docker-compose run --rm redis-load`.

   <a href="redis-limit-10.png"><img src="redis-limit-10.png" width="640" alt="Прогон с лимитом 10"></a>

2. При лимите 30 были разрешены все 6000 попыток. Команда `docker-compose run --rm -e REQUEST_LIMIT=30 redis-load`.

   <a href="redis-limit-30.png"><img src="redis-limit-30.png" width="640" alt="Прогон с лимитом 30"></a>

3. Были выполнены два раунда по 6000 попыток с теми же ключами. После первого раунда клиент подождал одну секунду и проверил, что счётчик первого пользователя истёк. В каждом раунде было разрешено 2000 попыток. Команда `docker-compose run --rm redis-load --repeat-window`.

   <a href="redis-window-reset.png"><img src="redis-window-reset.png" width="640" alt="Повторный раунд после истечения окна"></a>

## Остановка и удаление стенда

Чтобы остановить стенд с сохранением томов, выполните:

```sh
docker-compose stop
```

Для удаления контейнеров, сети и томов этой лабораторной выполните из `bigdata-lab`:

```sh
docker-compose --profile tools down --volumes
```

Команда удалит данные HDFS и результаты MapReduce, таблицу ClickHouse и журнал AOF Redis. При следующем запуске данные будут созданы заново.

После `down` можно удалить и два локальных образа лабораторной, если они были собраны:

```sh
docker image rm bigdata-lab-init:local bigdata-lab-redis-load:latest
```
