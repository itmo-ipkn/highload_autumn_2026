# Лабораторная работа №3

Лабораторная состоит из работы с тремя группами систем:
1 	HDFS + MapReduce 	блочное хранение с репликацией, batch-вычисления, отказоустойчивость
2 	ClickHouse 	колоночная аналитика на больших объёмах, роли и лимиты
3 	Redis 	in-memory структуры данных, персистентность и политика вытеснения

Всё поднимается одним docker-compose.yml; части можно запускать по отдельности профилями и явным перечислением сервисов.

Скринкаст [screencast.mp4](screencast.mp4) 

## 1 часть - Hadoop

Предварительно отдельным скриптом генерируется датасет, который затем подкладывается в HDFS при генерации контейнеров

В данном случае кол-во записей составило 5 млн записей, размер 220 мб

```bash
./scripts/generate_dataset.sh
docker compose -f docker-compose.part1.yml up -d --build
docker compose -f docker-compose.part1.yml logs -f init
```

![img.png](screenshots/img.png)
![img_1.png](screenshots/img_1.png)

В docker-compose.yml задано создание контейнеров с 1 namenode и 3 datanode

```bash
./scripts/capture_evidence.sh
```

Входной CSV занял 14 блоков HDFS: 13 по 32 MiB и последний в 12 байт. Реплики 3 по кол-ву datanode

![img_4.png](screenshots/img_4.png)

```bash
docker compose -f docker-compose.part1.yml run --rm job_no_combiner
```

![img_13.png](screenshots/img_13.png)

```bash
docker compose -f docker-compose.part1.yml run --rm job_with_combiner
```

![img_14.png](screenshots/img_14.png)

### Результат:

Combiner уменьшил число пар, переданных reducer, но не число записей mapper. Результат reducer совпал во всех трёх запусках на этом файле

### Гипотеза:

При трёх живых копиях каждого из блоков потеря одной из нод будет означать N недореплицированных блоков, но ни одного потерянного. SHA-256 и результат задачи не изменятся

```bash
docker compose -f docker-compose.part1.yml stop datanode2
```

```bash
./scripts/capture_evidence.sh
```

![img_17.png](screenshots/img_17.png)
![img_18.png](screenshots/img_18.png)
![img_19.png](screenshots/img_19.png)

```bash
docker compose -f docker-compose.part1.yml start datanode2
```

### Результат

После обнаружения отказа у всех восьми блоков осталось по две реплики; чтение до EOF и задача прошли. После возврата узла на прежнем томе каждый блок снова имел три живые реплики

```bash
docker compose -f docker-compose.part1.yml down -v
```

Оставновка контейнеров

# 2 часть - Clickhouse

```bash
cp .env.example .env
docker compose -f docker-compose.part2.yml up -d
docker compose -f docker-compose.part2.yml logs -f clickhouse
```

![img_5.png](screenshots/img_5.png)

```sql
select event_type, count(*)
from lab03.events
group by event_type;
```

![img_8.png](screenshots/img_8.png)

```sql
select toStartOfHour(event_time) AS hour, count(*) AS events
from lab03.events
group by hour
order by hour;
```

![img_9.png](screenshots/img_9.png)

```sql
select extract(month from event_time), count(*)
from events
group by extract(month from event_time);
```

![img_10.png](screenshots/img_10.png)

```sql
select user_id, count() AS purchases, sum(amount) AS total_amount
from lab03.events
where event_type = 'purchase'
group by user_id
order by total_amount desc
limit 10;
```

![img_11.png](screenshots/img_11.png)

```sql
select country, count() AS events, quantiles(0.5, 0.9, 0.99)(amount) AS quantil
from lab03.events
group by country
order by country;
```

![img_12.png](screenshots/img_12.png)

```bash
docker compose -f docker-compose.part2.yml down -v
```

### Результат

созданные пользователь с ограничениями может читать данные, но не вставлять новые. Распределение данных по типам и датам генерацией прошло равномерно, аналитические запросы показывают ожидаемый результат

# 3 часть - Redis

```bash
docker compose -f docker-compose.part3.yml up -d
```

![img_16.png](screenshots/img_16.png)

```bash
docker compose -f docker-compose.part3.yml logs -f redis
docker compose -f docker-compose.part3.yml logs -f redis_init
```

![img_15.png](screenshots/img_15.png)

redis.conf: appendonly yes, appendfsync everysec, maxmemory 256mb, maxmemory-policy allkeys-lfu

AOF включён: каждая пишущая команда дописывается в журнал, и после падения теряется не больше одной секунды (appendfsync everysec)
RDB-снимки оставляем как есть: они дешевле при восстановлении, но между снимками данные теряются.
256mb Взято с запасом к объёму наших ключей (50 пользователей), но с явным потолком,


```bash
./scripts/redis_evidence.sh
```

### Сценарий

Сценарий 1: ограничитель частоты запросов (rate limiter) на INCR + EXPIRE:
лимит 10 запросов в минуту на пользователя, нагрузка: 50 пользователей × 100 запросов

### Результат

Результат прогона: 5 000 операций, разрешено 500, заблокировано 4 500
(ровно 50 пользователей × лимит 10), TTL ключа после прогона — около 60 секунд,
`aof_enabled:1`, `aof_last_write_status:ok`, `maxmemory_policy:allkeys-lfu`.

![img_20.png](screenshots/img_20.png)

```bash
docker compose -f docker-compose.part3.yml down -v
```
