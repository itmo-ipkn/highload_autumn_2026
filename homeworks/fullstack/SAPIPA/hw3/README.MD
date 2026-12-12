# Большие данные и NoSQL

## Запуск

Для запуска нужен Docker Compose. Команды ниже выполняются в Bash из каталога `hw3`. Программы на C++ и Go собираются в контейнерах. Образ Hadoop рассчитан на `linux/amd64`.

```bash
docker compose up -d --build
docker compose wait hdfs-init
docker compose up -d --wait clickhouse redis
docker compose ps -a
```

У готового стенда ClickHouse и Redis имеют статус `healthy`, а `hdfs-init` — `Exited (0)`. Этот контейнер ждёт подключения трёх DataNode, загружает CSV в HDFS и завершает работу. При повторном запуске файл и таблица уже есть в именованных томах.

## Hadoop и MapReduce

### Блоки и реплики

Генератор на Go записывает в CSV пять полей — `event_id`, `user_id`, `type`, `produced_at` и `amount`. Вместо каждой десятитысячной записи он пишет `broken,row`. Так заранее известно, сколько ошибок должен найти mapper.

В кластере один NameNode и три DataNode. Для файла в 220 МиБ выбрал блок размером 32 МиБ. Получается семь блоков, их удобно проверить по одному. При `dfs.replication=3` у каждого DataNode есть копия каждого блока.

```bash
docker compose exec -T namenode getent hosts datanode1 datanode2 datanode3
docker compose exec -T namenode hdfs fsck /hw3/input/events.csv -files -blocks -locations
```

Файл занял 230 686 724 байта. Первые шесть блоков полные, в последнем 29 360 132 байта. Во всех семи строках `fsck` видно `Live_repl=3`. Адреса совпадают с выводом `getent`. На снимке `sed` убирает длинные идентификаторы дисков.

![Семь блоков HDFS и адреса трёх реплик каждого блока](screenshots/hadoop-blocks.png)

### Что изменил combiner

Задача считает количество событий и сумму `amount` по каждому типу. Mapper на C++ переводит суммы в копейки и прибавляет единицу к счётчику `Events.MalformedRows` за каждую битую строку. Возвраты в CSV записаны со знаком минус.

Оба запуска Hadoop Streaming в YARN читают один и тот же файл. Во втором запуске combiner группирует события по типу ещё на стороне mapper.

```bash
docker compose exec -T namenode /opt/hw3/run-job without-combiner
docker compose exec -T namenode /opt/hw3/run-job with-combiner
```

| Счётчик | Без combiner | С combiner |
| --- | ---: | ---: |
| `Map input records` | 5 879 932 | 5 879 932 |
| `MalformedRows` | 587 | 587 |
| `Map output records` | 5 879 345 | 5 879 345 |
| `Reduce input records` | 5 879 345 | 35 |
| `Reduce shuffle bytes` | 98 396 670 | 917 |

Из 5 879 932 строк mapper пропустил 587 битых. Осталось 5 879 345 записей. Hadoop считает `Map output records` до запуска combiner, поэтому значение одинаковое в обоих столбцах.

С combiner каждая из семи задач map передала по одной записи на каждый из пяти типов событий. Отсюда и 35 записей на входе reducer. Результаты совпали по всем типам. Например, для `purchase` в обоих запусках получилось `count = 1177116` и `amount_cents = 147134729371`.

![Счётчики Hadoop и результаты двух запусков в копейках](screenshots/hadoop-combiner.png)

### Что произойдёт при отключении DataNode

**Гипотеза.** Если остановить `datanode3`, у каждого блока останутся две копии. Файл должен читаться целиком, а MapReduce — вернуть те же суммы. Пока работают только два узла, разместить третью копию негде.

Для проверки чтения сравниваются SHA-256 всего файла до остановки узла и во время простоя.

```bash
set -o pipefail
docker compose exec -T namenode hdfs dfs -cat /hw3/input/events.csv | sha256sum
docker compose stop datanode3
docker compose exec -T namenode hdfs dfsadmin -report -live
```

NameNode замечает отключение с задержкой. Для следующего шага необходимо дождаться `Live datanodes (2)` в выводе последней команды.

```bash
docker compose exec -T namenode hdfs fsck /hw3/input/events.csv -files -blocks -locations
docker compose exec -T namenode hdfs dfs -cat /hw3/input/events.csv | sha256sum
docker compose exec -T namenode /opt/hw3/run-job with-combiner
docker compose start datanode3
```

После повторной регистрации третьего узла проверка выполняется ещё раз.

```bash
docker compose exec -T namenode hdfs dfsadmin -report -live
docker compose exec -T namenode hdfs fsck /hw3/input/events.csv -files -blocks -locations
```

При двух узлах `fsck` показал `HEALTHY` и одновременно `Under-replicated blocks: 7`. Все семь блоков можно было прочитать, хотя каждому не хватало одной копии. Контрольные суммы совпали, MapReduce вернул прежний результат. После запуска `datanode3` у каждого блока снова стало три реплики, а `Under-replicated blocks` снизилось до нуля.

![Чтение файла и запуск задачи на двух узлах, затем восстановление репликации](screenshots/hadoop-datanode.png)

## ClickHouse

При первом запуске ClickHouse 25.8.33.6 выполняет скрипты из `clickhouse/init/` по порядку. Они создают таблицу `events` на MergeTree, настраивают доступ и загружают 10 млн событий за сентябрь, октябрь и ноябрь 2026 года. В выборке 100 000 пользователей с ID от 1 до 100 000.

Партиции по `toYYYYMM(event_time)` позволяют пропускать целые месяцы при фильтре по дате. В ключе сортировки `(event_type, event_time, user_id)` первым поставил тип события, чтобы все покупки лежали рядом внутри каждой части таблицы.

HTTP доступен на `127.0.0.1:8123`, нативный протокол — на `127.0.0.1:9000`. Пароль `default` для локального запуска — `hw3_default_local`. Его можно задать через `HW3_CLICKHOUSE_ADMIN_PASSWORD`.

У `analyst_ro` есть право на чтение `default.events`. Пароль хранится в виде SHA-256-хеша. В профиле включён `readonly = 1`. На один запрос выделено до 2 ГиБ памяти и 30 секунд, на час — 100 запросов. При проверке сервер отклонил попытку вставки и 101-й запрос к таблице.

### Сколько событий каждого типа было за час

Все три запроса выполняются от имени `analyst_ro` в одной сессии Bash.

```bash
CH_ANALYST_PASSWORD=hw3_analyst_readonly
docker compose exec -T clickhouse clickhouse-client \
  --user analyst_ro --password "$CH_ANALYST_PASSWORD" --format TSVWithNames \
  < clickhouse/queries/01_hourly_events.sql |
  awk 'NR <= 11 {print} END {print "Hourly groups:", NR-1}' | column -t -s $'\t'
```

За 91 день получилось 10 920 групп — 91 × 24 часа × 5 типов. На снимке видны последние два часа. Сумма счётчиков за весь период равна 10 млн.

![Количество событий каждого типа за два последних часа и число групп за весь период](screenshots/clickhouse-01-hourly.png)

### Топ-10 покупателей

```bash
docker compose exec -T clickhouse clickhouse-client \
  --user analyst_ro --password "$CH_ANALYST_PASSWORD" --format PrettyCompactMonoBlock \
  < clickhouse/queries/02_top_buyers.sql
```

В сумму входят только события `purchase`. Здесь пригодился порядок сортировки. Для этого фильтра `EXPLAIN indexes = 1` показал, что достаточно прочитать 127 гранул из 1 222. В этом прогоне на первом месте пользователь `39471` с суммой 10 134,23. При новой генерации данных рейтинг может измениться, поскольку тип выбирается через `rand()`.

![Десять пользователей с наибольшей суммой покупок](screenshots/clickhouse-02-top-buyers.png)

### Квантили суммы по странам

```bash
docker compose exec -T clickhouse clickhouse-client \
  --user analyst_ro --password "$CH_ANALYST_PASSWORD" --format PrettyCompactMonoBlock \
  < clickhouse/queries/03_country_quantiles.sql
```

В каждой строке по порядку идут медиана, 90-й и 99-й процентили. Медиана во всех шести странах равна нулю. Здесь учитываются все события, а около 75% из них — просмотры и клики с нулевой суммой. Для остальных событий генератор чаще выбирает небольшие суммы. Функция `quantiles` даёт приближённую оценку, поэтому при повторном запуске значения могут немного отличаться.

![Медиана, 90-й и 99-й процентили суммы по странам](screenshots/clickhouse-03-country-quantiles.png)

## Redis

Ограничитель на Go пропускает 100 запросов от одного клиента за 8 секунд. Окно начинается с первого запроса. Lua-скрипт выполняет `INCR` и при значении счётчика `1` задаёт срок жизни ключа через `EXPIRE`. Дальше счётчик растёт с каждой попыткой, включая отклонённые. Срок жизни при этом не продлевается.

Redis записывает изменения в AOF с `appendfsync everysec`. Лимит памяти — 64 МиБ. При вытеснении активного ключа клиент получил бы ещё 100 запросов до конца окна. Поэтому выбрана политика `noeviction`. Если памяти не хватит, приложение получит ошибку записи.

### Проверка под нагрузкой

Во всех трёх прогонах 32 горутины отправляют 10 000 запросов. Меняется только число клиентов. Запросы распределяются между ними поровну.

```bash
docker compose build redis-load
docker compose --progress quiet run --rm -T redis-load
docker compose --progress quiet run --rm -T redis-load -clients 1
docker compose --progress quiet run --rm -T redis-load -clients 100
```

| Клиентов | Запросов на клиента | Разрешено | Отклонено |
| ---: | ---: | ---: | ---: |
| 1 | 10 000 | 100 | 9 900 |
| 20 | 500 | 2 000 | 8 000 |
| 100 | 100 | 10 000 | 0 |

При 20 клиентах `GET` показывает 500 попыток для одного ключа. Из них прошли первые 100, остальные 400 отклонены. При 100 клиентах каждый отправил ровно столько запросов, сколько разрешено за одно окно.

После нагрузки программа ждёт истечения TTL и проверяет тот же ключ. Во всех трёх случаях `EXISTS` вернул `0`, а первый запрос в новом окне прошёл со счётчиком `1`.

![Двадцать клиентов получили по сто разрешённых запросов](screenshots/redis-load.png)

![Один клиент исчерпал лимит после ста запросов](screenshots/redis-single-client.png)

![Сто клиентов отправили по сто запросов без отказов](screenshots/redis-hundred-clients.png)

## Остановка

```bash
docker compose down
```
