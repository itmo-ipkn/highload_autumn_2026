# Hadoop / ClickHouse / Redis — лабораторная работа

## Запуск

Docker Compose v2, Linux containers (Windows 10: Docker Desktop / WSL2). Рекомендуется 4–6 CPU, 10–12 ГБ RAM и 10 ГБ свободного диска. Все команды ниже выполняются из корня проекта в PowerShell или Bash. Hadoop использует LocalJobRunner: MapReduce читает распределённый HDFS, но вычисления выполняются локально внутри namenode, без YARN. Порты HDFS UI и ClickHouse опубликованы на хосте.

```sh
docker compose up -d --build
docker compose logs -f hdfs-init
```
После сообщения о файле нажмите Ctrl+C (это прекращает просмотр логов, не контейнеры). Инициализатор должен завершиться с кодом 0. ClickHouse создаёт данные при первом запуске; повторный запуск с сохранённым volume не должен заново наполнять таблицу.

### Российские зеркала при сборке

YUM использует архив CentOS 7.9 на `mirror.yandex.ru`, pip — `https://mirror.yandex.ru/pypi/web/simple/`. CentOS 7 не поддерживается, данный образ предназначен только для лабораторной. Mapper совместим с Python 3.6 и форматом времени генератора.

Для переопределения зеркал скопируйте `.env.example` в `.env` и измените значения. Для повторной сборки:

```sh
docker compose build --no-cache namenode redis-load
docker compose up -d --build
```

## 1. Hadoop и MapReduce

Один NameNode хранит метаданные, три DataNode — блоки. `dfs.replication=3`, `dfs.blocksize=16777216` (16 МиБ). Генератор создаёт CSV без заголовка размером не менее 220 МиБ, каждая 10 000-я строка намеренно повреждена. Ожидается 14 блоков (13 полных и последний неполный), по три реплики каждого.

```sh
docker compose exec namenode hdfs dfsadmin -report
docker compose exec namenode hdfs fsck /events/events.csv -files -blocks -locations
```

Скриншот 1: список блоков, три DataNode в locations и HEALTHY.

![HDFS: блоки и реплики](screenshots/01-hdfs-blocks.png)

### MapReduce

Mapper проверяет пять полей и выводит `type → (1, amount_in_cents)`. Денежные суммы хранятся в целых копейках, без ошибок float. Невалидная строка увеличивает `Quality.Malformed` и не попадает в результат. Reducer суммирует количество и копейки; он же используется как combiner, поскольку сложение ассоциативно и коммутативно.

```sh
docker compose exec namenode bash /lab/run.sh without
docker compose exec namenode bash /lab/run.sh with
docker compose exec namenode bash -c 'for m in without with; do echo ==== $m ====; grep -E "Map output records|Reduce input records|Combine input records|Combine output records|Malformed" /tmp/$m.log | tail -10; done'
docker compose exec namenode bash -c 'diff <(hdfs dfs -cat /results/without/part-*) <(hdfs dfs -cat /results/with/part-*) && echo RESULTS_IDENTICAL'
```

`Map output records` должен совпасть в обоих запусках: это количество записей, выпущенных mapper до combiner. Без combiner `Reduce input records` равен этому числу; с ним — существенно меньше, так как локальные агрегаты объединяются до shuffle. Точное число зависит от разбиения входа, spill и числа вызовов combiner; Hadoop не гарантирует его вызов. Итог и счётчик повреждений должны совпасть. В итогах `run.sh` суммы отображаются с двумя десятичными знаками.

Скриншот 2: сравнительные счётчики и RESULTS_IDENTICAL.

![MapReduce counters](screenshots/02-hadoop-combiner.png)

### Отказ DataNode

**Гипотеза до эксперимента:** после остановки одного DataNode каждый блок сохранит две доступные реплики. Файл останется доступным, MapReduce завершится; fsck покажет недостаточную репликацию. До возвращения третьего узла достичь replication=3 невозможно. После запуска узла реплики снова станут доступны; HDFS сверит их по block report. Это не доказывает устойчивость к отказу NameNode.

```sh
docker compose stop datanode3
docker compose exec namenode hdfs dfsadmin -report
docker compose exec namenode hdfs fsck /events/events.csv -files -blocks -locations

docker compose exec namenode hdfs dfs -checksum /events/events.csv
docker compose exec namenode bash /lab/run.sh failure
docker compose exec namenode bash -c 'diff <(hdfs dfs -cat /results/with/part-*) <(hdfs dfs -cat /results/failure/part-*) && echo FAILURE_RESULT_IDENTICAL'
docker compose start datanode3
docker compose exec namenode hdfs dfsadmin -report
docker compose exec namenode hdfs fsck /events/events.csv -files -blocks -locations
```

![HDFS отказ и восстановление](screenshots/03-hadoop-failure.png)

## 2. ClickHouse

Версия закреплена в compose. Данные в volume `ch`; SQL выполняется по порядку 01, 02, 03. PARTITION BY месяц позволяет ограничить чтение по периоду и управлять историей. ORDER BY (event_type,event_time,user_id) подходит для фильтра по типу и интервалу времени. Это ключ сортировки, не ограничение уникальности. Генератор: 10 млн строк, июль–сентябрь 2026 (92 дня), 100 тыс. пользователей, веса 50/25/12/10/3%, пять стран, экспоненциально преобразованная равномерная величина для ненулевых сумм. `view` и `click` имеют amount=0.

```sh
docker compose logs --tail=50 clickhouse
docker compose exec clickhouse clickhouse-client --password DefaultLab_2026 --query "SELECT count(),min(event_time),max(event_time),uniqExact(user_id) FROM lab.events"
docker compose exec clickhouse clickhouse-client --password DefaultLab_2026 --query "SHOW CREATE USER analyst_ro"
docker compose exec clickhouse clickhouse-client --password DefaultLab_2026 --query "SHOW CREATE QUOTA analyst_quota"
```

### Запрос 1 — события по часу и типу
```sh
docker compose exec clickhouse clickhouse-client --user analyst_ro --password AnalystLab_2026 --query "SELECT event_type,toStartOfHour(event_time) AS hour,count() AS events FROM lab.events GROUP BY event_type,hour ORDER BY hour,event_type LIMIT 25"
```
LIMIT ограничивает только отображение результата.

![ClickHouse события по часам](screenshots/04-clickhouse-hour.png)

### Запрос 2 — топ-10 покупателей
```sh
docker compose exec clickhouse clickhouse-client --user analyst_ro --password AnalystLab_2026 --query "SELECT user_id,sum(amount) AS total FROM lab.events WHERE event_type='purchase' GROUP BY user_id ORDER BY total DESC LIMIT 10"
```

![ClickHouse топ покупателей](screenshots/05-clickhouse-top.png)

### Запрос 3 — квантили по странам
```sh
docker compose exec clickhouse clickhouse-client --user analyst_ro --password AnalystLab_2026 --query "SELECT country,quantiles(0.5,0.9,0.99)(amount) AS q FROM lab.events GROUP BY country ORDER BY country"
```
Нули учитываются, поэтому медиана может быть нулевой; quantiles — приближённая агрегатная функция.

![ClickHouse квантили](screenshots/06-clickhouse-quantiles.png)

## 3. Redis — rate limiter

Выбран фиксированный интервал, начинающийся с первого запроса пользователя. INCR и EXPIRE выполняются атомарно внутри Lua, исключая потерю TTL при сбое между командами. Первые 30 запросов за 60 секунд допускаются, остальные отклоняются. AOF сохраняется в именованном volume. `maxmemory=128mb`, `noeviction`: нельзя досрочно удалять счётчики ограничения, иначе пользователь получит новую квоту. При исчерпании памяти запись завершается ошибкой; production-сервис должен отказать в запросе либо применять явно заданную fallback-политику. Фиксированное окно допускает всплеск на границе окон.

```sh
docker compose exec redis redis-cli CONFIG GET appendonly maxmemory maxmemory-policy
docker compose run --rm --build redis-load
```
100 пользователей × 100 запросов, 16 потоков; если тест уложится в 60 секунд, ожидается 3000 разрешённых и 7000 отклонённых, скрипт проверяет это assertion. Фактические throughput и latency измеряются, а не задаются заранее. Каждый запуск получает отдельный префикс ключей.

Скриншот 1: настройки Redis.

![Redis config](screenshots/07-redis-config.png)

Скриншот 2: результаты 10 000 операций, allowed/rejected, throughput и latency.

![Redis load](screenshots/08-redis-load.png)

Скриншот 3:

```sh
docker compose exec redis redis-cli GET rl:RUN_ID:0
docker compose exec redis redis-cli TTL rl:RUN_ID:0
docker compose exec redis redis-cli INFO persistence
docker compose exec redis redis-cli INFO stats
```

![Redis TTL and AOF](screenshots/09-redis-state.png)

