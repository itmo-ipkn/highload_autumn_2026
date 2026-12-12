# ClickHouse

## How to run

Copy .env and change `CLICKHOUSE_PASSWORD` and `ANALYST_RO_PASSWORD`.
```
cp .env.example .env
```

Build and start a container
```
docker compose build
docker compose up -d
```

Note: `02_users.sh` is used to avoid storing `ANALYST_RO_PASSWORD` in the repository (instead of `02_users.sql`).

## Verify config

### Row count (10 000 000)
```
docker compose exec clickhouse clickhouse-client \
  --query "SELECT count() FROM analytics.events"
```

### Analyst has read access (use password from .env)
```
export ANALYST_RO_PASSWORD=<your ANALYST_RO_PASSWORD from .env>
```

```
docker compose exec clickhouse clickhouse-client \
  --user analyst_ro --password "$ANALYST_RO_PASSWORD" \
  --query "SELECT count() FROM analytics.events"
```

### Analyst does not have write access
```
docker compose exec clickhouse clickhouse-client \
  --user analyst_ro --password "$ANALYST_RO_PASSWORD" \
  --query "INSERT INTO analytics.events VALUES (now(), 'view', 1, 'US', 0)"
```

## Analytical scripts

### Events by type and day-hour

```
docker compose exec clickhouse clickhouse-client --queries-file queries/q1_events_by_hour.sql
```

Note: date can be truncated if necessary.

![Screenshot-1-1](./assets/1-1.png)


### Top-10 users by purchase amount

```
docker compose exec clickhouse clickhouse-client --queries-file queries/q2_top_purchasers.sql
```

![Screenshot-2-1](./assets/2-1.png)

### Amount quantiles by country

```
docker compose exec clickhouse clickhouse-client --queries-file queries/q3_quantiles_by_country.sql
```

Note: the query can be updated if only `purchase` is needed.

![Screenshot-3-1](./assets/3-1.png)
