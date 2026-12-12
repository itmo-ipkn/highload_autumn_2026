# DDIA HW3, DevOps

Кротов Пётр

Группа: ____________________

[Репозиторий](https://github.com/KrotovPetr/highload_autumn_2026/tree/task-03-krotov/task-03)

HDFS с MapReduce, ClickHouse и Redis. Всё запускается через Docker Compose. Проверял на Ubuntu 24.04, 4 CPU и 11 GiB RAM. Все контейнеры работают на одной ВМ.

## Запуск

Нужны Docker с Compose, Python 3 на хосте, около 10 GiB свободной RAM и 10 GiB диска. При первой сборке скачиваются образы и пакеты.

```bash
bash scripts/setup.sh
docker compose up -d --build
bash scripts/wait-ready.sh
```

`setup.sh` создаёт пароли в `.env` и собирает `02_users.sql` из шаблона с SHA-256-хешем. Эти файлы исключены из Git. Сохраняйте `.env` вместе с volumes, иначе сохранённые в ClickHouse пароли будут отличаться от настроек клиента.

Образы закреплены по версиям: Hadoop 3.4.1, Java 11.0.26, ClickHouse 25.3.2.39, Redis 7.4.2 и Python 3.12.8 для нагрузки. В образ Hadoop добавлен Python 3 для Streaming-задачи.

Порты доступны на `127.0.0.1`:

| Сервис | Адрес |
|---|---|
| NameNode | http://localhost:19870 |
| YARN | http://localhost:18088 |
| ClickHouse | HTTP 8123, native 9000 |
| Redis | 16379 |

Остановка `docker compose stop` сохраняет данные. Для запуска достаточно `docker compose up -d`.

## Hadoop

Выбрал блок 32 MiB и репликацию 3. На файле чуть больше 224 MiB получилось восемь блоков. Последний занимает всего 40 байт, поскольку генератор дописывает строку целиком. Три реплики позволяют продолжить чтение при остановке одного DataNode. Этот опыт проверяет отказ контейнера, все три узла находятся на одной ВМ.

NameNode хранит метаданные в отдельном volume и форматируется только при первом запуске. У каждого DataNode свой volume с блоками. `hdfs-init` ждёт регистрации трёх узлов и выхода из safemode, создаёт CSV, загружает его в `/events/events.csv` и дожидается репликации. Повторный запуск использует существующий файл.

Генератор создаёт поля `event_id,user_id,type,produced_at,amount`. Каждая тысячная строка испорчена. В [manifest.json](artifacts/manifest.json) записаны размер, SHA-256 и ожидаемые агрегаты.

MapReduce запускается через Hadoop Streaming на YARN с одним ResourceManager и одним NodeManager. Приложениям выделено 3072 MiB. Map, reduce и AM запрашивают по 512 MiB с JVM heap 256 MiB. Проверки pmem/vmem NodeManager отключены; память его Docker-контейнера ограничена 4 GiB.

Mapper проверяет поля, дату и сумму. Битые строки пропускает и считает в `Events.BadRows`. Суммы хранит в целых сотых, чтобы складывать их без ошибок округления. На выходе mapper получается `type -> count, cents`. Combiner и reducer складывают обе компоненты.

### Сравнение combiner

```bash
python3 scripts/experiments.py hadoop
```

Скрипт запускает задачу с combiner и без него на одном CSV. В файле 4 837 108 строк, из них 4 837 битых. Оба результата совпали с манифестом.

| Counter | Без combiner | С combiner |
|---|---:|---:|
| Map input records | 4 837 108 | 4 837 108 |
| Map output records | 4 832 271 | 4 832 271 |
| Reduce input records | 4 832 271 | 35 |
| Combine input records | 0 | 4 832 271 |
| Combine output records | 0 | 35 |
| Events.BadRows | 4 837 | 4 837 |

Combiner сократил вход reducer с 4 832 271 до 35 записей. `Map output records` остался прежним, поскольку combiner работает с уже выданными mapper записями. Число 35 зависит от split и spill в этом запуске. Это уменьшение числа записей, время выполнения в такой же пропорции не сокращается.

| Тип | Количество | Суммарный amount |
|---|---:|---:|
| view | 962 586 | 0.00 |
| click | 967 422 | 0.00 |
| add_to_cart | 967 421 | 483 722 991.87 |
| purchase | 967 421 | 483 677 020.06 |
| refund | 967 421 | 483 773 099.25 |

Полный вывод [без combiner](artifacts/hadoop-plain.log) и [с combiner](artifacts/hadoop-combined.log). В JSON суммы записаны в целых сотых.

### Отказ DataNode

Гипотеза перед повторным запуском:

> Предполагаю, что при остановке одного из трёх DataNode файл останется доступным для чтения, а MapReduce завершится с прежними результатами: у каждого блока сохранятся две доступные реплики.
>
> После обнаружения отказа NameNode отчёт fsck покажет недостаточную репликацию всех восьми блоков исходного файла: доступны две копии при требуемых трёх.
>
> После возвращения DataNode с сохранёнными данными число доступных реплик каждого блока вернётся к трём, а количество under-replicated blocks — к нулю.

Гипотезу записал в [hypothesis.txt](artifacts/hypothesis.txt) перед повторным опытом. В первом прогоне её не было, его логи оставлены в `artifacts/failure-initial/`. Время записи и хеш текста есть в [hypothesis-before-stop.json](artifacts/hypothesis-before-stop.json).

```bash
python3 scripts/experiments.py failure
```

Скрипт останавливает `datanode-3`, проверяет fsck, читает весь файл и сравнивает SHA-256, запускает MapReduce. Затем возвращает узел в блоке `finally` и ждёт восстановления реплик.

| Состояние | Реплик на блок | Under-replicated blocks |
|---|---:|---:|
| До остановки | 3 | 0 |
| DataNode остановлен | 2 | 8 |
| DataNode вернулся | 3 | 0 |

Прогноз подтвердился. Файл прочитался с прежним SHA-256, MapReduce получил те же агрегаты и Counter. При двух репликах fsck оставляет статус `HEALTHY`, поскольку все блоки доступны. Для третьей копии нужен третий DataNode.

Установил `dfs.heartbeat.interval=1` и `dfs.namenode.heartbeat.recheck-interval=5000`, чтобы быстрее обнаруживать отказ. В одном из повторов число живых узлов уже уменьшилось до двух, а fsck ещё показывал три копии. Карта блоков обновилась примерно через четыре секунды. Поэтому скрипт ждёт обновления обоих отчётов. Снимки этого перехода сохранены в [журнале](artifacts/hdfs-replication-observations.jsonl) и `artifacts/failure-transient/`.

Логи [fsck до остановки](artifacts/hdfs-before-stop.log), [при отказе](artifacts/hdfs-degraded.log), [чтения файла](artifacts/hdfs-degraded-read.log), [MapReduce](artifacts/hadoop-degraded.log) и [восстановления](artifacts/hdfs-restored.log).

![Блоки и реплики HDFS](screenshots/hadoop-1.png)
![Счётчики MapReduce](screenshots/hadoop-2.png)
![Отказ и восстановление DataNode](screenshots/hadoop-3.png)

## ClickHouse

Таблица `homework.events` на MergeTree. Схема находится в [01_schema.sql](clickhouse/init/01_schema.sql).

Выбрал месячные разделы `PARTITION BY toYYYYMM(event_time)`. Их удобно удалять и выбирать по диапазону дат. Запросы без фильтра по времени читают все три месяца.

Ключ `ORDER BY (event_type, event_time, user_id)` поставил с типом события в начале, чтобы отбирать покупки по первичному индексу. Для группировки по странам требуется сканирование данных.

Init-файлы применяются в порядке `01_schema.sql`, `02_users.sql`, `03_seed.sh`. Seed использует `numbers(10000000)` и создаёт 10 млн событий с сентября по ноябрь 2026 года. ID пользователей лежат в диапазоне от 1 до 100 000, стран шесть.

Доли типов заданы как view 55%, click 25%, add_to_cart 10%, purchase 8%, refund 2%. У view и click сумма нулевая. Для остальных использовал распределение с тяжёлым хвостом по формуле `10 * pow(1 - u, -0.65)` с округлением до двух знаков. Получается много небольших сумм и редкие крупные.

В [queries.sql](clickhouse/queries.sql) три запроса из задания:

1. Количество событий по типам и часам.
2. Топ-10 пользователей по сумме покупок.
3. Квантили 0.5, 0.9 и 0.99 по странам.

Для первого запроса сохранён [полный вывод](artifacts/clickhouse-hourly-full.tsv), на скриншоте первые 15 групп. Квантили считаются по всем событиям. Медиана нулевая, поскольку примерно 80% событий имеют нулевую сумму.

У `analyst_ro` пароль хранится как SHA-256-хеш, выдан только SELECT на `homework.events`. Профиль задаёт `readonly=1`, `max_memory_usage=2000000000` и `max_execution_time=30`. Квота ограничивает пользователя ста запросами в час. Пароль `default` тоже непустой.

Проверка квоты создала временного пользователя с тем же профилем. Сто запросов прошли, 101-й получил `QUOTA_EXCEEDED`. Ключ квоты `user_name` сохраняет отдельный лимит для аналитика. Для теста использован `SELECT number FROM numbers(1)`, поскольку `SELECT 1` не учитывается в квоте.

[Проверки данных и настроек](artifacts/clickhouse-checks.log), [профиль](artifacts/clickhouse-analyst-settings.log), [отказ записи](artifacts/clickhouse-write-denied.log) и [квота](artifacts/clickhouse-quota.json).

![События по часам](screenshots/clickhouse-1.png)
![Топ покупателей](screenshots/clickhouse-2.png)
![Квантили по странам](screenshots/clickhouse-3.png)

## Redis

Сделал лидерборд на sorted set. `ZADD` задаёт score участника, `ZREVRANGE` возвращает топ-10. В тесте тысяча участников, ожидаемый порядок известен заранее и проверяется скриптом.

Включены `appendonly yes` и `appendfsync everysec`. Выбрал `maxmemory 128mb` и `noeviction`, чтобы сохранить рейтинг при нехватке памяти. В этом случае запись может получить OOM. При allkeys-lru Redis мог бы удалить весь ключ лидерборда. Лимит контейнера 256 MiB оставляет место для служебной памяти и AOF.

В каждом прогоне выполнено 10 000 команд ZADD и 2 000 чтений топа. Проверил 1, 10 и 50 соединений с одинаковым начальным состоянием. Pipeline не используется. Измеряется время команд клиента в Docker-сети, без подключения и финальной проверки.

| Соединений | Команд | Операций/с | p95, мс | Ошибок | Топ-10 совпал |
|---:|---:|---:|---:|---:|---|
| 1 | 12000 | 7669.05 | 0.185 | 0 | да |
| 10 | 12000 | 12753.16 | 0.978 | 0 | да |
| 50 | 12000 | 17600.05 | 3.439 | 0 | да |

При большей конкурентности выросло число операций в секунду и задержка отдельной команды. Это измерения на одной ВМ для выбранного набора команд.

После штатного перезапуска Redis топ-10 сохранился. При аварии `appendfsync everysec` допускает потерю примерно последней секунды изменений.

Результаты [для одного](artifacts/redis-c1.json), [десяти](artifacts/redis-c10.json) и [пятидесяти](artifacts/redis-c50.json) соединений. [Проверка AOF](artifacts/redis-aof-recovery.log).

![Одно соединение](screenshots/redis-1.png)
![Десять соединений](screenshots/redis-2.png)
![Пятьдесят соединений](screenshots/redis-3.png)

## Повторение проверок

```bash
python3 -m unittest discover -s tests -v
python3 scripts/experiments.py hadoop
python3 scripts/experiments.py clickhouse
python3 scripts/experiments.py quota
python3 scripts/experiments.py redis
```

Вывод и результаты сохраняются в `artifacts/`. Скрипты сверяют агрегаты, счётчики и рейтинг с ожидаемыми значениями.

`bash scripts/clean-start.sh` проверяет запуск с пустыми volumes. На время проверки он останавливает основной стенд, создаёт `ddia-hw3-clean`, затем удаляет тестовый проект и возвращает основной. [Проверка прошла](artifacts/clean-start.log), после повторного запуска в ClickHouse осталось 10 млн строк.

## Демонстрация

```bash
bash scripts/demo-hadoop.sh
bash scripts/demo-clickhouse.sh
bash scripts/demo-redis.sh
```

Команды выводят готовые результаты. Скриншоты собраны из сохранённого вывода команд. Скринкаст добавлю отдельно.
