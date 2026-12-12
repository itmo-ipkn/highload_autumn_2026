# DDIA HW3, DevOps

Кротов Пётр. Группа: ____________________

## Запуск

Нужны Docker Compose, Python 3 и около 10 GiB свободной RAM. Проверено на Ubuntu 24.04, 4 CPU и 11 GiB RAM. Из корня репозитория:

```bash
cd task-03
bash scripts/setup.sh
docker compose up -d --build
bash scripts/wait-ready.sh
```

Скрипты сами создают данные, таблицы и пользователей. Пароли записываются в `.env`, SQL аналитика собирается из шаблона с SHA-256-хешем. Эти файлы исключены из Git. Сохраняйте `.env` вместе с volumes.

Порты на localhost: NameNode 19870, YARN 18088, ClickHouse 8123 и 9000, Redis 16379. `docker compose stop` сохраняет данные, `docker compose up -d` запускает стенд повторно.

## Hadoop

Один NameNode и три DataNode с отдельными volumes. Выбрал блок 32 MiB, чтобы CSV размером 224 MiB разбился на несколько блоков. Репликация 3 сохраняет доступность при отказе одного DataNode. Все контейнеры находятся на одной ВМ.

Генератор создал 4 837 108 строк, из них 4 837 битых. Получилось восемь блоков, последний занимает 40 байт. Mapper пропускает битые строки и считает их в `Events.BadRows`. Количество и сумму в целых сотых складывают combiner и reducer. MapReduce запускается через Hadoop Streaming на YARN.

| Counter | Без combiner | С combiner |
|---|---:|---:|
| Map output records | 4 832 271 | 4 832 271 |
| Reduce input records | 4 832 271 | 35 |
| Events.BadRows | 4 837 | 4 837 |

Combiner сократил вход reducer до 35 записей. Выход mapper остался прежним, поскольку combiner работает после него. Агрегаты обоих запусков совпали с [манифестом](artifacts/manifest.json). Число 35 зависит от split и spill конкретного запуска.

Логи [без combiner](artifacts/hadoop-plain.log) и [с combiner](artifacts/hadoop-combined.log). [Агрегаты](artifacts/hadoop-combined.json).

### Отказ DataNode

Гипотеза перед повторным запуском:

> Предполагаю, что при остановке одного из трёх DataNode файл останется доступным для чтения, а MapReduce завершится с прежними результатами: у каждого блока сохранятся две доступные реплики.
>
> После обнаружения отказа NameNode отчёт fsck покажет недостаточную репликацию всех восьми блоков исходного файла: доступны две копии при требуемых трёх.
>
> После возвращения DataNode с сохранёнными данными число доступных реплик каждого блока вернётся к трём, а количество under-replicated blocks — к нулю.

[Гипотеза](artifacts/hypothesis.txt) и [время её записи](artifacts/hypothesis-before-stop.json) сохранены до повторного опыта. Первый прогон был без гипотезы, его логи остались в `artifacts/failure-initial/`.

После остановки `datanode-3` осталось по две реплики, under-replicated blocks стало 8. Полное чтение сохранило SHA-256, MapReduce получил прежние агрегаты. После возврата узла снова стало три реплики и ноль under-replicated blocks. Прогноз подтвердился.

Для опыта заданы `dfs.heartbeat.interval=1` и `dfs.namenode.heartbeat.recheck-interval=5000`. Карта блоков обновилась примерно на четыре секунды позже числа живых узлов. Скрипт ждёт обновления fsck и возвращает DataNode в блоке `finally`.

Логи [отказа](artifacts/hdfs-degraded.log), [чтения](artifacts/hdfs-degraded-read.log), [MapReduce](artifacts/hadoop-degraded.log) и [восстановления](artifacts/hdfs-restored.log).

![Блоки и реплики](screenshots/hadoop-1.png)
![Счётчики MapReduce](screenshots/hadoop-2.png)
![Отказ и восстановление](screenshots/hadoop-3.png)

## ClickHouse

ClickHouse 25.3.2.39, таблица `homework.events` на MergeTree. Init загружает 10 млн событий за сентябрь, октябрь и ноябрь 2026 года. ID пользователей от 1 до 100 000, стран шесть.

Выбрал `PARTITION BY toYYYYMM(event_time)` для работы с месячными разделами. В `ORDER BY (event_type, event_time, user_id)` тип события стоит первым, чтобы отбирать покупки по первичному индексу.

Доли событий: view 55%, click 25%, add_to_cart 10%, purchase 8%, refund 2%. У view и click сумма нулевая, у остальных распределение с тяжёлым хвостом.

[SQL-запросы](clickhouse/queries.sql) считают события по типам и часам, топ покупателей и квантили по странам. Медиана суммы нулевая, поскольку около 80% событий имеют нулевую сумму. [Полный почасовой результат](artifacts/clickhouse-hourly-full.tsv), на скриншоте первые 15 групп.

У `analyst_ro` профиль `readonly=1`, лимит памяти 2 GB, времени 30 секунд и квота 100 запросов в час. Пароль хранится как SHA-256-хеш, пароль `default` непустой. Проверены [запрет записи](artifacts/clickhouse-write-denied.log) и [отказ на 101-м запросе](artifacts/clickhouse-quota.json). Для проверки квоты использован `numbers(1)`, поскольку `SELECT 1` в неё не входит.

![События по часам](screenshots/clickhouse-1.png)
![Топ покупателей](screenshots/clickhouse-2.png)
![Квантили по странам](screenshots/clickhouse-3.png)

## Redis

Лидерборд на sorted set, `ZADD` задаёт score, `ZREVRANGE` возвращает топ-10. В рейтинге тысяча участников.

Включены AOF и `appendfsync everysec`. Выбрал `maxmemory 128mb` и `noeviction`, чтобы сохранить рейтинг при нехватке памяти. Новые записи в этом случае могут получить OOM. Лимит контейнера 256 MiB оставляет запас для AOF и служебной памяти.

Каждый прогон содержит 10 000 ZADD и 2 000 чтений топа, без pipeline. Измеряется время команд клиента в Docker-сети.

| Соединений | Команд | Операций/с | p95, мс | Ошибок |
|---:|---:|---:|---:|---:|
| 1 | 12000 | 7669.05 | 0.185 | 0 |
| 10 | 12000 | 12753.16 | 0.978 | 0 |
| 50 | 12000 | 17600.05 | 3.439 | 0 |

С ростом конкурентности выросли throughput и задержка. Во всех прогонах топ-10 совпал с ожидаемым. После [штатного перезапуска](artifacts/redis-aof-recovery.log) рейтинг сохранился. При аварии `everysec` допускает потерю примерно последней секунды изменений.

![Одно соединение](screenshots/redis-1.png)
![Десять соединений](screenshots/redis-2.png)
![Пятьдесят соединений](screenshots/redis-3.png)

## Проверки и демонстрация

Из каталога `task-03`:

```bash
python3 -m unittest discover -s tests -v
python3 scripts/experiments.py hadoop
python3 scripts/experiments.py failure
python3 scripts/experiments.py clickhouse
python3 scripts/experiments.py quota
python3 scripts/experiments.py redis
```

`bash scripts/clean-start.sh` проверяет запуск с пустыми volumes. На время проверки он останавливает основной стенд и затем возвращает его. [Проверка прошла](artifacts/clean-start.log), повторный запуск сохранил 10 млн строк без дубликатов.

Для показа готовых результатов:

```bash
bash scripts/demo-hadoop.sh
bash scripts/demo-clickhouse.sh
bash scripts/demo-redis.sh
```

Скриншоты собраны из сохранённого вывода команд. Скринкаст добавлю отдельно.
