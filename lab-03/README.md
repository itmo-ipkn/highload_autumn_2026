
# 1 часть

./scripts/generate_dataset.sh
docker compose -f docker-compose.part1.yml up -d --build
docker compose -f docker-compose.part1.yml logs -f init

![img.png](../screenshots/img.png)
![img_1.png](../screenshots/img_1.png)

./scripts/capture_evidence.sh

![img_4.png](../screenshots/img_4.png)

docker compose -f docker-compose.part1.yml run --rm job_no_combiner
![img_13.png](../screenshots/img_13.png)

docker compose -f docker-compose.part1.yml run --rm job_with_combiner
![img_14.png](../screenshots/img_14.png)

./scripts/compare_results.sh

## Гипотеза:

docker compose -f docker-compose.part1.yml stop datanode2
./scripts/capture_evidence.sh
![img_17.png](../screenshots/img_17.png)
![img_18.png](../screenshots/img_18.png)
![img_19.png](../screenshots/img_19.png)

docker compose -f docker-compose.part1.yml start datanode2

## Результат

docker compose -f docker-compose.part1.yml down -v

# 2 часть

cp .env.example .env
docker compose -f docker-compose.part2.yml up -d
docker compose -f docker-compose.part1.yml logs -f clickhouse

![img_5.png](../screenshots/img_5.png)

```sql
select event_type, count(*)
from lab03.events
group by event_type;
```

![img_8.png](../screenshots/img_8.png)

```sql
select toStartOfHour(event_time) AS hour, count(*) AS events
from lab03.events
group by hour
order by hour;
```

![img_9.png](../screenshots/img_9.png)

```sql
select extract(month from event_time), count(*)
from events
group by extract(month from event_time);
```

![img_10.png](../screenshots/img_10.png)

```sql
select user_id, count() AS purchases, sum(amount) AS total_amount
from lab03.events
where event_type = 'purchase'
group by user_id
order by total_amount desc
limit 10;
```

![img_11.png](../screenshots/img_11.png)

```sql
select country, count() AS events, quantiles(0.5, 0.9, 0.99)(amount) AS quantil
from lab03.events
group by country
order by country;
```

![img_12.png](../screenshots/img_12.png)

docker compose -f docker-compose.part2.yml down -v

# 3 часть

docker compose -f docker-compose.part3.yml up -d

![img_16.png](../screenshots/img_16.png)

docker compose -f docker-compose.part3.yml logs -f redis
docker compose -f docker-compose.part3.yml logs -f redis_init

![img_15.png](../screenshots/img_15.png)

./scripts/redis_evidence.sh
docker compose -f docker-compose.part3.yml down -v
