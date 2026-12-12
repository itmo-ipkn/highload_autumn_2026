# HW 3.

## Запуск стенда

```bash
docker compose up --build
```

| Сервис | Адрес с хоста | Учётные данные для локального стенда |
|---|---|---|
| HDFS NameNode UI | `http://127.0.0.1:9870` | — |
| ClickHouse | `127.0.0.1:8123` (HTTP), `127.0.0.1:9000` (native) | `default` / `clickhouse_password`, `analyst_ro` / `hw3-analyst-local` |
| Redis | `127.0.0.1:6379` | `redis_password` |
| FastAPI | `http://127.0.0.1:8000/docs` | — |

## 1. Hadoop и MapReduce

### Шаг 1

```bash
docker compose exec -T namenode hdfs fsck /events/events.csv -files -blocks -locations
```

Файл занял 220 201 000 байт и разбился на 14 блоков. У каждого блока `Live_repl=3`, а `Under-replicated blocks` равно 0. Каждый из блоков существует на каждой из трех датанод.

![](./screenshots/01.png)

### Шаг 2

```bash
docker compose exec -T namenode bash /lab/hadoop/run_mapreduce.sh compare
```

Режим `compare` сам запускает обе задачи (без combiner и с ним), выводит итоговые счётчики и сверяет результаты.

![](./screenshots/02.png)


В обоих прогонах mapper выдал 4 520 475 записей. При этом на первом этапе (без combiner) все они поступили в reducer, во втором же варианте (с combiner) записи сначала сгруппировались по типу события внутри каждого сплита, и reducer получил 70 записей с частичными итогами.


### Шаг 3

Гипотеза:  У каждого из 14 блоков останутся две живые реплики, поэтому `fsck` покажет 14 недореплицированных блоков и 0 потерянных. Полное чтение и MapReduce должны завершиться с прежними результатами. После возврата узла ожидаются три живые реплики на блок и ноль недореплицированных блоков.

Сначала сохраните в терминале исходную SHA-256 файла.

```bash
docker compose exec -T namenode bash -o pipefail -c 'hdfs dfs -cat /events/events.csv | sha256sum'
```

Остановите третий узел и проверьте реплики.

```bash
docker compose stop datanode3
docker compose exec -T namenode hdfs fsck /events/events.csv -files -blocks -locations
```

Если NameNode ещё показывает три живые реплики, повторите `fsck` через несколько секунд. Когда в отчёте будет `Under-replicated blocks: 14` и `Missing blocks: 0`, прочитайте файл целиком и запустите MapReduce. SHA-256 должна совпасть с исходной, а результаты задачи с шагом 2.

```bash
docker compose exec -T namenode bash -o pipefail -c 'hdfs dfs -cat /events/events.csv | sha256sum'
docker compose exec -T namenode bash /lab/hadoop/run_mapreduce.sh with-combiner
```

Верните узел и повторите `fsck` после его регистрации. Ожидаются `Live_repl=3` у каждого блока и `Under-replicated blocks: 0`.

```bash
docker compose start datanode3
docker compose exec -T namenode hdfs fsck /events/events.csv -files -blocks -locations
```

![](./screenshots/03.png)

Во время отказа `fsck` показал 14 недореплицированных блоков, 0 потерянных и две живые реплики у каждого блока, после возврата ноды репликация была восстановлена.

## 2. ClickHouse

```bash
docker compose exec -T clickhouse clickhouse-client \
  --user analyst_ro --password hw3-analyst-local \
  --multiquery --queries-file /lab/queries.sql --format PrettyCompact
```

**Число событий по типам и часам.**

![](./screenshots/04.png)

**Топ-10 пользователей по покупкам.**

![](./screenshots/05.png)

**Квантили amount по странам.**

![](./screenshots/06.png)

## 3. Redis и FastAPI

В качестве политики вытеснения в данном случае выбран `noeviction`. В таком варианте приложение более строго соблюдает установленный рейт лимит, однако потенциально жертвует доступностью - в случае если размер DB редиса упрется в лимит по памяти (64Мб), то внесение новых INCR записей приостановится, а значит приложение перестанет отвечать на часть запросов. По согласованию с бизнесом возможен вариант `volatile-ttl` политики - в таком случае даже в моменты пиковой для редиса нагрузки прием запросов приложением не остановится, так как редис будет выселять ключи с наименьшим ttl. 

[load.py](./redis/load.py) делает HTTP-запросы к FastAPI. Лимит - 100 запросов в окно 30 секунд для одного клиента. Каждый запуск получает новый идентификатор клиента и печатает число ответов `200` и `429`, время прогона и запросы в секунду.


```bash
docker compose exec -T rate-limit-api python load.py --requests 5000 --concurrency 20
```

![](./screenshots/07.png)

```bash
docker compose exec -T rate-limit-api python load.py --requests 10000 --concurrency 40
```

![](./screenshots/08.png)

```bash
docker compose exec -T rate-limit-api python load.py --requests 20000 --concurrency 60
```

![](./screenshots/09.png)

Так как все 3 попытки укладывались в 30-секундное окно, то клиент в итоге получал только 100 ответов с `200`, остальные упирались в рейт лимит с `429`. Если прогон длится больше 30 секунд, открывается следующее окно и число ответов `200` может превышать 100.
