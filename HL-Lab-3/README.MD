# HW3. Большие данные и NoSQL

[Задание](https://docs.google.com/document/d/1GouqK7LSYR5RxrgpPWYzuZyqds0a7Wz8OBEclJGbNew/edit) · [Инструкция по запуску и проверке](docs/hadoop.md)

## Часть 1. Hadoop и MapReduce

Поднял один NameNode и три DataNode через Docker Compose.
Репликация — **3**, размер блока — **32 МиБ**. Такой размер позволяет разбить
файл на несколько блоков и получить небольшой отчёт `fsck`.

Запуск из корня проекта:

```bash
docker compose -f hadoop/docker-compose.yml up -d --build
docker compose -f hadoop/docker-compose.yml logs -f hdfs-init
```

Дальше нужно дождаться завершения `hdfs-init` с кодом 0.

### 1. Генерация и загрузка файла

Генератор на Go создаёт CSV с полями `event_id, user_id, type, produced_at, amount`.
Init-сервис сам создаёт каталоги и загружает файл в HDFS.

Размер файла — **209 715 218 байт** (чуть больше 200 МиБ), количество строк — **4 300 912**.

### 2. Блоки и реплики

Проверил файл через `hdfs fsck -files -blocks -locations`.
Получилось **7 блоков**, у каждого по **3 реплики** на разных DataNode.

![Блоки и расположение реплик](docs/images/hadoop/h-1.png)

### 3. MapReduce и битые строки

Задача на Go через Hadoop Streaming считает количество событий и сумму `amount`
по каждому типу. Суммы считаются в целых копейках.
Битые строки пропускаются и учитываются в Counter `Events.BadRows`: их **430**.

Вычисления выполняются через LocalJobRunner, данные читаются из распределённого HDFS.

### 4. Сравнение с combiner и без него

```bash
docker compose -f hadoop/docker-compose.yml run --rm mapreduce /opt/lab/scripts/run-job.sh both
```

| Счётчик | Без combiner | С combiner |
| --- | ---: | ---: |
| Map output records | 4 300 482 | 4 300 482 |
| Combine input records | 0 | 4 300 482 |
| Combine output records | 0 | 35 |
| Reduce input records | 4 300 482 | 35 |
| Events.BadRows | 430 | 430 |

`Map output records` считается до combiner, поэтому не меняется.
Combiner складывает промежуточные результаты по типам: вместо отдельных событий
reducer получает частичные итоги. В этом запуске получилось 35 записей:
семь map-задач по пять типов событий. Итоговые количества и суммы совпали.

![Счётчики с combiner и без него](docs/images/hadoop/h-2.png)

### 5. Остановка DataNode

**Гипотеза до эксперимента:** после остановки одного узла останутся две копии
каждого блока, поэтому чтение и MapReduce продолжат работать.
После возвращения узла снова будут доступны три копии.

Остановил `datanode3`. Получил **7 under-replicated blocks**, средняя репликация
снизилась до **2.0**, потерянных блоков — **0**.

![Блоки после остановки DataNode](docs/images/hadoop/h-3.1.png)

Полное чтение файла прошло успешно, SHA-256 совпал.

![Чтение файла при остановленном DataNode](docs/images/hadoop/h-3.2.png)

MapReduce тоже завершился успешно, суммы и `BadRows=430` остались прежними.

![MapReduce при остановленном DataNode](docs/images/hadoop/h-3.3.png)

В сохранённом проверочном прогоне после возвращения узла репликация
восстановилась до **3.0**, under-replicated blocks — **0**.

**Вывод:** гипотеза подтвердилась. Для чтения нужна доступная копия каждого
блока; большинство DataNode само по себе не требуется.

## Часть 2. ClickHouse

### 1. Запуск

Использую образ `clickhouse/clickhouse-server:25.8.1.5101`, именованный volume
для `/var/lib/clickhouse` и порты 8123 и 9000. SQL из `clickhouse/init/`
применяется автоматически в порядке `01_`, `02_`, `03_`.

```bash
docker compose -f clickhouse/docker-compose.yml up -d --wait
```

### 2. Таблица events

Создал `lab.events` на MergeTree: `event_time DateTime('UTC')`,
`event_type LowCardinality(String)`, `user_id UInt64`,
`country LowCardinality(String)`, `amount Decimal(12,2)`.

`PARTITION BY toYYYYMM(event_time)` разбивает данные по месяцам.
`ORDER BY (event_type, event_time, user_id)` позволяет быстрее отбирать покупки
для топ-10: записи одного типа находятся рядом.

### 3. Пользователь и ограничения

Для `default` задан непустой пароль. У `analyst_ro` пароль хранится как SHA-256-хеш,
есть только SELECT на `lab.events`. Профиль: `readonly=1`, память **2 ГБ**,
время запроса **30 секунд**. Квота — **100 запросов в час**.
Попытки записи и отключения readonly отклонены; квота проверена до `QUOTA_EXCEEDED`.
Учебные пароли указаны в инструкции.

### 4. Данные

Через `INSERT ... SELECT ... FROM numbers(10000000)` загрузил **10 000 000 строк**
за сентябрь–ноябрь 2026 года. `user_id` — от **1 до 100 000**.
Типы выбираются через `rand()` с весами 55%, 25%, 12%, 6%, 2%
для view, click, add_to_cart, purchase и refund.
Суммы имеют логнормальное распределение с верхней границей 1 000 000;
для view и click сумма равна нулю. Перезапуск проверен: строки не дублируются.

### 5. Запросы

Выполнил три запроса под `analyst_ro`:

1. [Количество событий по типам и часам](clickhouse/queries/01_events_by_hour.sql) — 10 920 групп.

![Количество событий по типам и часам](docs/images/ClickHouse/ch-1.png)

2. [Топ-10 пользователей по сумме purchase](clickhouse/queries/02_top_buyers.sql) — 10 строк.

![Топ-10 пользователей по сумме покупок](docs/images/ClickHouse/ch-2.png)

3. [quantiles(0.5, 0.9, 0.99) по странам](clickhouse/queries/03_quantiles_by_country.sql) — 5 стран.

![Квантили сумм по странам](docs/images/ClickHouse/ch-3.png)

## Часть 3. Redis

### 1. Запуск и настройки

Использую Redis `7.4.12-alpine`, отдельный volume для `/data` и порт 6379 на localhost.
Включил AOF: `appendonly yes`, `appendfsync everysec`.
Лимит памяти — **128 МиБ**, политика — **noeviction**.
Лидерборд хранится в одном ключе, поэтому вытеснение удалило бы всю таблицу.
Лучше получить ошибку записи при заполнении памяти и сохранить имеющиеся баллы.

```bash
docker compose -f redis/docker-compose.yml up -d --wait
```

### 2. Лидерборд на Sorted Set

В ключе `lab:leaderboard:load` храню пользователей и их баллы.
`ZADD` добавляет участника или обновляет его общий балл,
`ZREVRANGE ... 0 9 WITHSCORES` возвращает топ-10.

### 3. Нагрузка и скриншоты

Go-программа делает **20 000 ZADD и 20 ZREVRANGE**: 20 раундов по 1000 пользователей.
Записи отправляются через pipeline по 1000 команд. В конце проверяются
количество участников и все итоговые баллы. Повторный прогон заменяет только тестовый ключ.

```bash
docker compose -f redis/docker-compose.yml run --rm --build load
```

Прогон прошёл без ошибок: **1000 участников**, все баллы совпали, `CHECK OK`.
20 020 команд выполнились примерно за **53,8 мс**, скорость — около
**372 тыс. команд/с**. Это результат одного клиента с pipeline по 1000 команд.

![Настройки Redis и результат нагрузки](docs/images/Redis/r-1.png)

В таблице осталось 1000 участников. В топе — `user:1000` с 21 000 баллами,
затем `user:999` с 20 999 и дальше по убыванию.

![Количество участников и топ-10](docs/images/Redis/r-2.png)

После перезапуска количество участников и топ остались прежними.
В отдельном проверочном прогоне также совпала контрольная сумма всей таблицы,
состояние AOF — `ok`.

![Лидерборд после перезапуска Redis](docs/images/Redis/r-3.png)
