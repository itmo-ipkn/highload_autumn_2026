# DDIA, осень 2026 — DevOps HW3

Студент: **Кротов Пётр**
Группа: ____________________
Репозиторий решения: [KrotovPetr/highload_autumn_2026, ветка task-03-krotov](https://github.com/KrotovPetr/highload_autumn_2026/tree/task-03-krotov/task-03)

Код и результаты подготовлены для ветки `task-03-krotov` по прямому указанию пользователя. Рабочий стенд находится на ВМ в `~/ddia-hw3`. PR в репозиторий курса оформляется отдельно.

Три независимых стенда в одном Docker Compose: HDFS + Hadoop Streaming на YARN, ClickHouse и Redis. Работа выполнена внутри существующей ВМ. Terraform, yc, ycp и управление облачными ресурсами не используются.

## Запуск

Требования: Linux x86_64, Docker Engine с Compose, Python 3 на хосте, около 10 GiB доступной RAM и 10 GiB диска. Проверено на Ubuntu 24.04, 4 CPU, 11 GiB RAM. При первой сборке нужен доступ к реестрам образов и пакетным репозиториям.

```bash
bash scripts/setup.sh
docker compose up -d --build
bash scripts/wait-ready.sh
docker compose ps -a
```

`setup.sh` создаёт случайные локальные пароли в `.env`, SHA-256-хеш аналитика и `clickhouse/init/02_users.sql` из шаблона. Эти три файла исключены из source control. Повторный запуск сохраняет пароли. `.env` нельзя заменять при сохранённых volumes: пароль уже созданного аналитика остаётся в ClickHouse.

NameNode форматируется только при отсутствии `VERSION`. Init-сервис ждёт три DataNode и выход из safemode, генерирует CSV и манифест, создаёт каталоги HDFS, загружает файл и дожидается replication=3. Повторный запуск использует существующий файл. В ClickHouse native entrypoint применяет `01_schema.sql`, `02_users.sql`, `03_seed.sh` в алфавитном порядке; seed выполняет `INSERT ... SELECT ... FROM numbers(10000000)`. При существующих данных entrypoint пропускает инициализацию.

Образы: Hadoop 3.4.1, Java 11.0.26, ClickHouse 25.3.2.39, Redis 7.4.2, Python 3.12.8 для нагрузки. Hadoop скопирован из официального образа в слой Java 11 + Ubuntu + Python 3; Python 2 из исходного образа не используется.

Все volumes и сеть принадлежат Compose-проекту `ddia-hw3`. HDFS/YARN и Redis работают в лабораторной доверенной сети; опубликованные порты привязаны к `127.0.0.1`. Для доступа с рабочего компьютера:

```bash
ssh -N -l peterkrotov2001 \
  -L 19870:127.0.0.1:19870 \
  -L 18088:127.0.0.1:18088 \
  -L 8123:127.0.0.1:8123 \
  158.160.212.194
```

NameNode UI: <http://localhost:19870>, YARN UI: <http://localhost:18088>. ClickHouse: HTTP 8123, native 9000. Redis на хосте: 16379. Остановка с сохранением данных: `docker compose stop`; запуск: `docker compose up -d`.

## Проверки и эксперименты

```bash
python3 -m unittest discover -s tests -v
python3 scripts/experiments.py hadoop
python3 scripts/experiments.py clickhouse
python3 scripts/experiments.py quota
python3 scripts/experiments.py redis
```

Команды сохраняют настоящий вывод и проверяемые JSON-итоги в `artifacts/`. Ошибка команды, неверные суммы, неправильный Counter, неожиданные данные ClickHouse или неправильный лидерборд завершают проверку с ненулевым кодом.

Проверка запуска с пустыми volumes и повторного старта прошла: [clean-start.log](artifacts/clean-start.log). Она подтвердила автоматическую инициализацию и сохранение 10000000 строк без повторного seed. Для повторения: `bash scripts/clean-start.sh`. Команда временно останавливает основной стенд, создаёт отдельный проект `ddia-hw3-clean`, удаляет только его тестовые контейнеры/volumes и возвращает основной стенд.

Для повторения отказа сначала самостоятельно запишите гипотезу в `artifacts/hypothesis.txt`, затем выполните:

```bash
python3 scripts/experiments.py failure
```

Скрипт сохраняет гипотезу, её SHA-256 и время до остановки, останавливает только `datanode-3`, ждёт обнаружения отказа, проверяет fsck, SHA-256 полного чтения и MapReduce, затем возвращает узел в блоке `finally` и дожидается восстановления реплик.

## Hadoop / HDFS / MapReduce

### Выбор параметров

`dfs.blocksize=33554432` (32 MiB), `dfs.replication=3`. Размер блока достаточно мал, чтобы файл от 200 МБ разбился на несколько блоков и MapReduce получил несколько входных split. Репликация 3 позволяет читать каждый блок при отказе одного DataNode. Все контейнеры находятся на одной ВМ: опыт демонстрирует отказ контейнера, а не физической машины.

Генератор пишет целые CSV-строки до достижения 224 MiB, поэтому фактический размер немного больше порога: получилось **8 блоков с 3 репликами каждый**. Поля: `event_id,user_id,type,produced_at,amount`. Каждая тысячная строка испорчена. Точный размер, SHA-256, ожидаемые суммы и количества сохраняются в [manifest.json](artifacts/manifest.json).

MapReduce действительно выполняется на YARN: один ResourceManager, один NodeManager, очередь `default`, лимит ресурсов приложений 3072 MiB. Map/reduce/AM запрашивают по 512 MiB, JVM heap — 256 MiB. Проверки pmem/vmem NodeManager отключены для контейнерной лаборатории; жёсткий общий лимит контейнера NodeManager — 4 GiB.

Mapper валидирует поля, дату и сумму. Битая строка увеличивает `Events.BadRows` через stderr Hadoop Streaming и не попадает в выход. Денежные значения преобразуются в целые копейки. Mapper выдаёт `type → (1, cents)`; combiner и reducer суммируют обе компоненты. Поэтому повторное применение combiner сохраняет результат. В Counter нет подсчёта промежуточных строк combiner.

### Результаты combiner

Обработано **4 837 108 строк**, из них **4 837 битых**, **4 832 271 корректных**. Итоги обоих запусков совпали с манифестом генератора.

| Counter | Без combiner | С combiner |
|---|---:|---:|
| Map input records | 4 837 108 | 4 837 108 |
| Map output records | 4 832 271 | 4 832 271 |
| Reduce input records | 4 832 271 | 35 |
| Combine input records | 0 | 4 832 271 |
| Combine output records | 0 | 35 |
| Events.BadRows | 4 837 | 4 837 |

`Map output records` одинаков, поскольку combiner агрегирует уже выданные mapper записи. `Reduce input records` уменьшился примерно в **138 065 раз**: до shuffle локально сложены значения одинакового типа. Количество вызовов combiner и его выход зависят от split и spill; значение 35 — измерение этого запуска, а не гарантия Hadoop. Сокращение записей не означает такой же множитель ускорения времени задачи.

Полный вывод: [без combiner](artifacts/hadoop-plain.log), [с combiner](artifacts/hadoop-combined.log). В JSON суммы представлены в копейках.

| Тип | Количество | Суммарный amount |
|---|---:|---:|
| view | 962 586 | 0.00 |
| click | 967 422 | 0.00 |
| add_to_cart | 967 421 | 483 722 991.87 |
| purchase | 967 421 | 483 677 020.06 |
| refund | 967 421 | 483 773 099.25 |

### Отказ DataNode

**Моя гипотеза перед повторным экспериментом:**

> Предполагаю, что при остановке одного из трёх DataNode файл останется доступным для чтения, а MapReduce завершится с прежними результатами: у каждого блока сохранятся две доступные реплики.

> После обнаружения отказа NameNode отчёт fsck покажет недостаточную репликацию всех восьми блоков исходного файла: доступны две копии при требуемых трёх.

> После возвращения DataNode с сохранёнными данными число доступных реплик каждого блока вернётся к трём, а количество under-replicated blocks — к нулю.

Формулировка предоставлена студентом и сохранена до повторного запуска в [artifacts/hypothesis.txt](artifacts/hypothesis.txt). В первом прогоне гипотеза не была записана; его логи и контрольная запись сохранены в `artifacts/failure-initial/`. Контрольная запись повторного запуска: [hypothesis-before-stop.json](artifacts/hypothesis-before-stop.json).

**Результат повторного запуска:** гипотеза подтверждена. Все восемь блоков имели по две доступные реплики при остановленном узле; полное чтение сохранило SHA-256, агрегаты и Counter MapReduce совпали с манифестом. После возврата узла у каждого блока снова три реплики, under-replicated blocks = 0.

Наблюдения: при двух живых DataNode все 8 блоков стали under-replicated, доступных реплик каждого блока осталось 2. Полное чтение файла сохранило исходный SHA-256; MapReduce завершился, суммы и Counter совпали с исходными. После возвращения третьего DataNode с прежним volume репликация вернулась к 3, under-replicated blocks — к 0. HDFS может считать файл `HEALTHY` при under-replication: все блоки доступны, хотя желаемого количества реплик нет.

`dfs.heartbeat.interval=1`, `dfs.namenode.heartbeat.recheck-interval=5000` сокращают ожидание обнаружения отказа для лабораторного опыта. Проверка ждёт изменения количества живых узлов и обновления карты блоков в fsck. В повторном опыте обнаружен переходный момент: отчёт уже показывал два живых DataNode, но fsck ещё учитывал три реплики каждого блока. Через примерно четыре секунды fsck показал две реплики и восемь under-replicated blocks. Поэтому скрипт опрашивает fsck до достижения нужного состояния с ограничением ожидания; журнал сохранён в [hdfs-replication-observations.jsonl](artifacts/hdfs-replication-observations.jsonl), переходный отчёт первого повтора — в `artifacts/failure-transient/`. Пока доступны только два DataNode, разместить третью реплику на отдельном узле невозможно.

Логи: [исходный fsck](artifacts/hdfs-healthy.log), [отказ](artifacts/hdfs-degraded.log), [полное чтение](artifacts/hdfs-degraded-read.log), [MapReduce при отказе](artifacts/hadoop-degraded.log), [восстановление](artifacts/hdfs-restored.log).

![HDFS: блоки и реплики](screenshots/hadoop-1.png)
![MapReduce: сравнение counters](screenshots/hadoop-2.png)
![HDFS: отказ и восстановление](screenshots/hadoop-3.png)

## ClickHouse

Таблица `homework.events`: `event_time DateTime('UTC')`, `event_type LowCardinality(String)`, `user_id UInt64`, `country LowCardinality(String)`, `amount Decimal(12,2)`. Engine — MergeTree.

`PARTITION BY toYYYYMM(event_time)` создаёт месячные разделы и позволяет управлять данными по месяцам. Запросы без фильтра по времени читают все три раздела. `ORDER BY (event_type,event_time,user_id)` группирует типы событий; фильтр `event_type='purchase'` может использовать первичный индекс. Группировка по странам сканирует данные: страна не является началом ключа сортировки.

Seed создаёт **10 000 000 строк** в интервале **2026-09-01 .. 2026-11-30 UTC**, user_id — **1..100000**, страны — RU/US/DE/CN/IN/BR. Вероятности типов: view 55%, click 25%, add_to_cart 10%, purchase 8%, refund 2%. Для ненулевых сумм используется тяжёлый хвост `10 * (1-u)^(-0.65)` с последующим округлением до двух знаков; view/click имеют amount=0.

Проверены число строк, три месяца, границы user_id, распределения и отсутствие ненулевых сумм view/click. Запросы находятся в [queries.sql](clickhouse/queries.sql):

1. Количество событий по `event_type` и `toStartOfHour(event_time)`.
2. Топ-10 пользователей по `sum(amount)` среди purchase.
3. `quantiles(0.5,0.9,0.99)(amount)` по странам.

Для первого запроса сохранён [полный результат](artifacts/clickhouse-hourly-full.tsv), на скриншоте показаны первые 15 групп. Квантили рассчитаны по всем типам событий, поэтому при доле view+click около 80% медиана равна нулю.

`analyst_ro` аутентифицируется SHA-256-хешем. Профиль: `readonly=1`, `max_memory_usage=2000000000` байт (2 GB), `max_execution_time=30` секунд. Выдан только SELECT на `homework.events`. Проверены действующие настройки и отказ INSERT без добавления строк. Пароль `default` непустой и генерируется случайно.

Квота `analyst_hourly` ограничивает пользователя 100 учитываемыми запросами за час. Проверка создаёт временного пользователя с тем же профилем и той же квотой, выполняет **100 успешных запросов и получает QUOTA_EXCEEDED на 101-м**, затем удаляет пользователя. Ключ квоты — `user_name`, поэтому аналитик сохраняет собственный бюджет. Для проверки используется `SELECT number FROM numbers(1)`: тривиальный `SELECT 1` освобождён от учёта квот.

Проверки: [схема, пользователи, распределения и ограничения](artifacts/clickhouse-checks.log), [профиль аналитика](artifacts/clickhouse-analyst-settings.log), [запрет записи](artifacts/clickhouse-write-denied.log), [квота](artifacts/clickhouse-quota.json).

![ClickHouse: события по часам](screenshots/clickhouse-1.png)
![ClickHouse: топ-10 пользователей](screenshots/clickhouse-2.png)
![ClickHouse: квантили](screenshots/clickhouse-3.png)

## Redis

Сценарий — лидерборд на sorted set. `ZADD` устанавливает score пользователя, `ZREVRANGE ... WITHSCORES` получает топ-10. Повторные записи обновляют score существующего участника. Скрипт проверяет 1000 участников и точный состав/порядок топ-10.

Конфигурация: `appendonly yes`, `appendfsync everysec`, `maxmemory 128mb`, `maxmemory-policy noeviction`. Выбор noeviction сохраняет лидерборд при нехватке памяти: новые записи могут получить ошибку OOM, которую приложение должно обрабатывать. Политика allkeys-lru могла бы удалить весь ключ рейтинга. Лимит контейнера 256 MiB оставляет запас для служебной памяти и AOF.

В каждом прогоне **10000 ZADD + 2000 ZREVRANGE**. Конкурентность — 1, 10 и 50 соединений. Начальное состояние и последовательность логических операций одинаковы, pipeline не используется. Измеряется время команд клиента в Docker-сети; подключение и финальная проверка не включены. Это лабораторные измерения на одной ВМ.

| Соединений | Измеренных операций | Операций/с | p95, мс | Ошибок | Правильный топ-10 |
|---:|---:|---:|---:|---:|---|
| 1 | 12000 | 7669.05 | 0.185 | 0 | да |
| 10 | 12000 | 12753.16 | 0.978 | 0 | да |
| 50 | 12000 | 17600.05 | 3.439 | 0 | да |

В этих прогонах конкурентность повышает throughput и одновременно увеличивает задержку отдельной команды. Проверка после штатного перезапуска Redis подтвердила сохранение топ-10 через AOF. `appendfsync everysec` допускает потерю примерно последней секунды записей при аварии; штатный перезапуск не проверяет этот сценарий.

Исходные результаты: [c1](artifacts/redis-c1.json), [c10](artifacts/redis-c10.json), [c50](artifacts/redis-c50.json), [восстановление AOF](artifacts/redis-aof-recovery.log).

![Redis: конкурентность 1](screenshots/redis-1.png)
![Redis: конкурентность 10](screenshots/redis-2.png)
![Redis: конкурентность 50](screenshots/redis-3.png)

## Скриншоты и демонстрация

Девять PNG — снимки страниц отчёта, построенных из сохранённого вывода реальных команд. Исходные логи приложены рядом.

Для ручной демонстрации готовых результатов выполните из каталога решения:

```bash
bash scripts/demo-hadoop.sh
bash scripts/demo-clickhouse.sh
bash scripts/demo-redis.sh
```

Скрипты показывают файл, блоки и реплики HDFS, агрегаты завершённой MapReduce-задачи, число строк и топ покупателей ClickHouse, рейтинг Redis и результаты завершённых нагрузочных прогонов.

Финальный скринкаст студент записал самостоятельно. Он добавляется отдельно; видеофайлы в эту публикацию кода не включены.

## Сдача

По требованиям курса после завершения нужны публичный репозиторий и PR в <https://github.com/itmo-ipkn/highload_autumn_2026>. Публикация этой ветки с решением разрешена пользователем; создание PR требует отдельного указания. Перед возможной сдачей заполнить группу и ссылку на учебный репозиторий. Пользовательская гипотеза зафиксирована до повторного опыта; повторный опыт подтвердил прогноз. `.env`, хеш и сгенерированный SQL пользователей исключены из публикации.

Заголовок: `[devops] HW3 — Кротов Пётр, <группа>`. В описании — студент, группа, ссылки на решение и скринкаст. PR из этого окружения не отправлен.

## Документация

- [MapReduce и combiner](https://hadoop.apache.org/docs/r3.4.1/hadoop-mapreduce-client/hadoop-mapreduce-client-core/MapReduceTutorial.html)
- [HDFS: репликация и обнаружение отказов](https://hadoop.apache.org/docs/r3.4.1/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html)
- [ClickHouse Docker и init-скрипты](https://clickhouse.com/docs/get-started/setup/self-managed/docker)
- [ClickHouse users](https://clickhouse.com/docs/reference/statements/create/user), [profiles](https://clickhouse.com/docs/reference/statements/create/settings-profile), [quotas](https://clickhouse.com/docs/reference/statements/create/quota)
- [Redis eviction](https://redis.io/docs/latest/develop/reference/eviction/), [persistence](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/)
