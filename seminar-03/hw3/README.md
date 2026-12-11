# HW-3 — Hadoop/HDFS MapReduce, ClickHouse, Redis

Three independent stacks that all start with one command. Everything the demo needs
is prepared by one-shot services or init scripts: there is no manual setup.

```bash
cp .env.example .env
docker compose up -d --wait
bash scripts/run.sh          # runs the three demos and renders the screenshots
```

`scripts/run.sh` starts the stack, waits for every service with a healthcheck, runs
`scripts/part1.sh`, `part2.sh`, `part3.sh` and renders `screenshots/partN_0K.png` from
the captured transcripts. The raw transcripts are kept in `screenshots/raw/`, so every
PNG is exactly the output of the command printed in it — nothing is retyped.

## Layout

```
compose.yaml
hadoop/
  conf/      core-site.xml hdfs-site.xml mapred-site.xml yarn-site.xml
             capacity-scheduler.xml log4j.properties
  stream/    mapper.py combiner.py reducer.py job.sh generate_events.py
clickhouse/
  initdb/    01_schema.sql 02_users.sql 03_seed.sql
  queries/   01_events_by_type_and_hour.sql
             02_top10_users_by_purchase_sum.sql
             03_quantiles_by_country.sql
redis/       redis.conf load.py Dockerfile
scripts/     run.sh part1.sh part2.sh part3.sh render_screenshots.py
screenshots/ 9 PNGs (3 per part) + raw/ transcripts
```

## Ports

| Service           | URL                       |
|-------------------|---------------------------|
| NameNode UI       | http://127.0.0.1:9870     |
| YARN UI           | http://127.0.0.1:8088     |
| HDFS RPC          | namenode:9000 inside the network, published as 127.0.0.1:9010 |
| ClickHouse HTTP   | http://127.0.0.1:8123     |
| ClickHouse native | 127.0.0.1:9000            |
| Redis             | 127.0.0.1:6379            |

HDFS RPC and the ClickHouse native protocol both want 9000, so on the host the HDFS
RPC is published as 9010 and ClickHouse keeps 9000. Inside the compose network the
HDFS address is still `namenode:9000`, which is what `core-site.xml` contains.

Images are pinned: `apache/hadoop:3.4.1`, `clickhouse/clickhouse-server:24.3`,
`redis:7.4-alpine`.

---

# Part 1 — HDFS + MapReduce

## What the stack is

One NameNode and three DataNodes, each DataNode with its own named volume, so the
replicas live in three different storage locations. YARN is used (ResourceManager +
three NodeManagers, one NodeManager colocated with each DataNode so a container runs
on the node that holds the block).

```yaml
dfs.replication = 3
dfs.blocksize   = 33554432   # 32 MB
```

## Data and how it gets there

The one-shot `hadoop-init` service does everything: it waits until all three DataNodes
have registered, creates `/data`, `/output` and `/user` in HDFS, generates
10,000,000 rows in the CSV layout `event_id,user_id,type,produced_at,amount`
(`hadoop/stream/generate_events.py`, 462,199,100 bytes = 440.8 MB, so the "at least
200 MB" requirement is satisfied with a comfortable margin), and `hdfs dfs -put`s the
file. Exactly 1000 rows are deliberately malformed (six kinds: wrong number of columns,
unknown event type, non-numeric amount, negative amount, empty `user_id`, empty
`event_id`) so the custom counter has something to count. The transcript of that run is
kept as `screenshots/raw/hadoop_init.txt`; nothing is created by hand, and the service is
idempotent, so a second `docker compose up` does not reload the file.

## The MapReduce job

`hadoop/stream/job.sh` runs `hadoop-streaming` on YARN with three scripts that are
distributed through the Hadoop distributed cache:

- `mapper.py` — parses one CSV line, validates it (5 fields, known type, numeric non-negative
  `amount`, non-empty ids), skips a bad line and writes
  `reporter:counter:DataQuality,BadRecords,1` to stderr, otherwise emits
  `event_type \t 1,<amount_in_cents>`;
- `combiner.py` — partial aggregation of the values of one key, used only in the second run
  so the two runs can be compared;
- `reducer.py` — final aggregation, prints `event_type \t count \t sum(amount)`.

Amounts are carried in cents so that the summation is exact integer arithmetic; the reducer
converts them back to a decimal string.

**Why 32 MB and replication 3.** The input file is 440.8 MB (462,199,100 bytes,
10,000,000 generated rows). With the HDFS default 128 MB block the whole file would be
4 blocks, i.e. 4 map tasks — too few to show parallelism over three DataNodes. 32 MB
gives 14 blocks (`fsck` reports exactly 14) and therefore 14 splits, so every DataNode
holds several blocks and the job is distributed; at the same time 32 MB is still far
above the "many tiny blocks" anti-pattern (a 1 MB block on a 440 MB file would produce
~440 blocks and 440 tiny tasks, where the NameNode metadata and the task setup dominate
the cost, and block locations become unreadable in `fsck`). With replication 3 the file
occupies ~1.3 GB of DataNode storage.
Replication 3 is the value that makes the outage experiment meaningful: every block
has three copies on three different DataNodes, so stopping one node leaves the data
readable but UNDER_REPLICATED, and re-replication is observable.

**Hypothesis (written before the experiment).** Because each block has three replicas
on three DataNodes, stopping `datanode3` must not fail a read: the NameNode will
answer `fsck` with blocks that have 2 of 3 replicas (UNDER_REPLICATED), and reads must
still complete from the surviving replicas. I expect the re-replication to happen
within a few minutes after the node comes back, because the NameNode marks a node dead
after `dfs.namenode.heartbeat.recheck-interval` (30 s here) and then creates replication
jobs. For the combiner I expect `Map output records` to stay ~10M in both runs, while
`Reduce input records` drops to about the number of distinct keys (5 event types ×
number of map tasks × spills) when a combiner is used; without a combiner it must equal
the map output. The custom `DataQuality,BadRecords` counter must be 1000 in both runs
(the generator injects exactly 1000 malformed rows).

## Screenshot 1 — cluster, block size, replication, block locations

![part 1 screenshot 1](screenshots/part1_01.png)

## Screenshot 2 — the same job twice: with and without a combiner

![part 1 screenshot 2](screenshots/part1_02.png)

## Screenshot 3 — DataNode outage, reads still work, recovery

![part 1 screenshot 3](screenshots/part1_03.png)

---

# Part 2 — ClickHouse

## Table and key choice

```sql
ENGINE = MergeTree
PARTITION BY toYYYYMM(event_time)
ORDER BY (event_type, event_time)
```

**Why this partition key.** All three required analytical queries work on a time
range, so the partition key must be derived from time. Monthly partitions give exactly
three partitions for the three-month data set, which is what `system.parts` shows; a
per-day key would give 90 parts (too much per-part overhead and small parts lose the
benefit of the primary index), and a single partition would make the time filter
non-prunable. Monthly partitioning also matches the real workload pattern: old months
are immutable and queried less, so ClickHouse's own merge policies work well there.

**Why this sort key.** Query 1 filters/groups by `event_type` and a time range, query 2
filters by `event_type = 'purchase'` then aggregates per user, query 3 groups by country
over the whole table. Putting `event_type` first makes the granules contiguous per type
— the low-cardinality type is exactly the column that is always in the predicate — and
`event_time` second makes the time-range filter a range scan inside the granule instead
of a full scan. `LowCardinality(String)` for `event_type` and `country` keeps the
index small. `user_id` is not in the sort key: putting it first would break the time
pruning and the type filter, and the top-10 query aggregates over all purchases anyway.

## User, limits, quota

`analyst_ro` is created with `IDENTIFIED WITH sha256_hash` (the stored credential is the
SHA-256 of the password, `system.users.auth_type = sha256_password`), `readonly = 1`,
`max_memory_usage = 2 GB`, `max_execution_time = 30 s`, `max_result_rows = 10000`, and a
separate quota `analyst_ro_hourly` (`FOR INTERVAL 1 hour MAX queries = 100`). In
ClickHouse 24.3 a quota can carry only one restriction, so the memory/time limits live
as user settings and only the query rate is a quota object. The `default` user also has a
password (`.env` / `CLICKHOUSE_PASSWORD`), so an anonymous connection is rejected.

## Data

10,000,000 rows over three months (2026-09-01 … 2026-11-30), `user_id` in 1..100000,
weighted event types (65/15/8/7/5 %), uneven long-tailed `amount`, `amount = 0` for
`view`/`click`, peak-hour skew. Seeded by `clickhouse/initdb/03_seed.sql`, which runs on
first start of the container and is skipped when the named volume already exists.

**Hypothesis (written before the experiment).** The seed writes rows for three calendar
months, so `system.parts` must show exactly three active partitions
(202609/202610/202611) with ~3.3M rows each. Rows per event type must land within a
couple of percentage points of the weights 65/15/8/7/5, `countIf(amount = 0)` must equal
the row count only for `view` and `click` (the types that have no money), and the peak
hours must be visibly denser than the night hours. Because the primary key is
`(event_type, event_time)` inside a monthly partition, a query that restricts one month
and one type must read a fraction of the parts; the quota is aligned to clock hours, so
the 101st query inside a fresh window must be refused with `QUOTA_EXCEEDED`, while the
`default` user in the same window is not affected.

## Screenshot 1 — table engine, partition key, sort key, three partitions

![part 2 screenshot 1](screenshots/part2_01.png)

## Screenshot 2 — three analytical queries as `analyst_ro`

![part 2 screenshot 2](screenshots/part2_02.png)

## Screenshot 3 — user settings, quota, grants, quota denial

![part 2 screenshot 3](screenshots/part2_03.png)

---

# Part 3 — Redis

## Scenario

Fixed-window rate limiter: `INCR ratelimit:<client_id>:<window_number>`, `EXPIRE` for
`window` seconds on the first request of the window, allow while the counter is ≤ limit,
deny above it. 12000 operations from 200 simulated clients, limit 20 requests per 60 s
window, and enough data written to reach `maxmemory` so that eviction really fires.

## Why these settings

- `appendonly yes` + `appendfsync everysec` — durability across a restart is the point
  of the experiment; `everysec` is the standard trade-off (at most one second of writes
  can be lost, and the load loop is not slowed by an fsync per write).
- `maxmemory 64mb` — small on purpose, so the load script can reach the limit and
  eviction is observable in `INFO memory` / `evicted_keys`.
- `maxmemory-policy volatile-lru` — every key in this scenario (a window counter) has a
  TTL, so volatile keys are the eviction candidates. Under pressure Redis evicts the
  least recently used window counter, i.e. a request that happened long ago and no longer
  matters; that is cheaper than erroring out. `noeviction` would make the limiter return
  errors exactly when the API is busiest, and `allkeys-lru` would also evict the
  non-expiring snapshot keys that the durability proof checks. The trade-off is fail-open:
  an evicted counter can let one extra request through in a window, which is acceptable
  for a rate limiter and is the standard reason to prefer eviction over `noeviction`.

**Hypothesis (written before the experiment).** After the load reaches `maxmemory`,
`evicted_keys` must become non-zero, the checkpoint keys (`hw3:snapshot:*`, no TTL,
`volatile-lru` cannot evict them) must still be present, and after
`docker compose restart` the SHA-256 checksum of the checkpoint must be identical to the
checksum taken before the restart, because the AOF is replayed on startup. `evicted_keys`
is expected to read 0 after the restart because the counter resets.

## Screenshot 1 — persistence and memory settings, read back from the running server

![part 3 screenshot 1](screenshots/part3_01.png)

## Screenshot 2 — the scenario under load

![part 3 screenshot 2](screenshots/part3_02.png)

## Screenshot 3 — the data survives a restart (AOF replay)

![part 3 screenshot 3](screenshots/part3_03.png)

---

## Conclusions

### Part 1 — HDFS + MapReduce

- **Block layout matched the prediction.** `fsck` reports exactly 14 blocks for the
  462,199,100-byte file (13 × 33,554,432 B + a last block of 25,991,484 B), each with
  `Live_repl=3` and three locations on `172.23.0.5`, `172.23.0.7`, `172.23.0.8` — the three
  DataNodes. With the 128 MB default there would have been 4 blocks, so 32 MB was the
  right choice for showing distribution over three nodes.
- **The job processed 10,000,000 rows and skipped exactly the malformed ones**:
  `Map input records=10000000`, `Map output records=9999000`, `DataQuality,BadRecords=1000`
  in both runs. The per-type output is the same for the two runs, so the skipped rows only
  affected the counter, not the result.
- **Combiner effect (the number the task asks for).** Without a combiner
  `Reduce input records = 9,999,000` — the whole map output is shuffled. With a combiner
  `Combine input records = 9,999,210`, `Combine output records = 280`, and
  `Reduce input records = 70`. The shuffle moved 128,398,458 bytes without a combiner and
  1,720 bytes with one — a ~75,000x reduction of the network/shuffle volume.
  70 = 5 keys × 14 map tasks: the combiner emits up to 5 keys per spill (280 in total,
  because some tasks spilled more than once), and the merge of the spill files inside each
  map task collapses them to 5 keys per task before the shuffle. So the hypothesis
  ("Reduce input records falls to about distinct keys × map tasks") is confirmed; the exact
  value is lower than the raw combine output because of that per-task merge.
  `Spilled Records` is 29,997,000 without a combiner and 350 with one, which also shows the
  effect of `mapreduce.task.io.sort.mb=32` + `spill.percent=0.2`: the 108 MB of map output
  cannot fit in one buffer, so the combiner ran on every spill rather than once at the end.
  `Combine input records` is 210 higher than `Map output records` because one map task was
  killed and re-run (`Killed map tasks=1`), and the counters accumulate over attempts.
- **Outage behaviour matched the prediction.** After `docker compose stop datanode3` the
  NameNode declared it dead in 110 s (two `dfs.namenode.heartbeat.recheck-interval` cycles
  plus the heartbeat interval), `dfsadmin -report` showed `Live datanodes (2)` and
  `Under replicated blocks: 35` — the file's 14 blocks plus the blocks of the earlier job
  outputs on the surviving nodes; `fsck` for the file showed all 14 blocks as
  "Target Replicas is 3 but found 2 live replica(s)", i.e. UNDER_REPLICATED but readable.
  `hdfs dfs -cat` still returned rows and the streaming job still completed successfully
  during the outage (`Rack-local map tasks=14`, no failed tasks), because every block still
  had two live replicas. Recovery: after `docker compose start datanode3` all blocks were
  `Live_repl=3` and `Status: HEALTHY` 17 s later, with `Under replicated blocks: 0`.
  Reads are served from any surviving replica; only writes would have needed the missing
  replica to be re-created, which is what the replication monitor did.

### Part 2 — ClickHouse

- **Partitioning matched the prediction.** `system.parts` shows exactly three active
  partitions — 202609 (3,333,333 rows, 45,509,237 B), 202610 (3,333,333 rows,
  45,550,436 B), 202611 (3,333,334 rows, 44,146,542 B). 135,206,215 bytes on disk for
  10,000,000 rows, i.e. ~13 % of the 462 MB CSV: `LowCardinality(String)` plus
  per-partition indexing is what makes the table small enough that a full scan is cheap.
  The data spans `2026-09-01 00:00:01 … 2026-11-30 23:59:58` and `user_id` 1 … 100000.
- **Type mix landed on the configured weights** (65.02 / 15.00 / 8.01 / 6.97 / 5.00 %),
  and `countIf(amount = 0)` equals the row count exactly for `view` (6,502,230) and
  `click` (1,500,318) and is 0 for every other type — the only types without money, as
  intended. Country mix is the configured 40/20/15/10/8/7 %.
- **Peak-hour skew is visible**: on 2026-11-15 the 10:00–17:00 hours hold 8,300–8,527 rows
  each against 2,674–2,852 rows in the night hours, about 3× denser.
- **Pruning works as designed** (`EXPLAIN indexes=1`, a separate measurement whose verbatim
  output is kept as `screenshots/raw/part2_explain.txt`):
  for a one-day query with `event_type = 'purchase'` ClickHouse keeps 1 of 7 parts
  (partition pruning), and the primary-key index narrows it to **2 granules of 407** in that
  partition, i.e. it reads the purchase granules instead of scanning the day. Query 1
  without the type predicate reads all 407 granules of that partition — that is the cost of
  grouping over all types, so the `event_type`-first order is only a benefit when the type is
  in the predicate, which is exactly the case for query 2.
- **Query 3 (quantiles)** shows p50 = 0 for every country, because 65 % of the rows have
  `amount = 0`; the upper quantiles differ per country (RU [0, 64.31, 343.39],
  DE [0, 63.57, 295.56], US [0, 63.57, 318.58], KZ [0, 62.73, 343.39],
  BY [0, 64.31, 326.64], CN [0, 59.62, 334.92]), which is the long-tailed `amount`
  distribution combined with the per-country weights. A "median amount" on this data set is
  meaningless on its own — the median is zero by construction, so the useful numbers are p90
  and p99. Note that `quantiles()` in ClickHouse is an approximate aggregate function
  (sampled when there are millions of values per group), so the exact figures in the
  screenshot can differ slightly from a re-run of the same query; the README quotes the
  numbers from the captured transcript.
- **Query 2 (top-10 users by purchase sum)**: user 71835 with 21 purchases and 7,279.11 is
  first, while users with more purchases (24) are below it — the sum is driven by the tail of
  the amount distribution, not by the number of purchases.
- **User and quota.** `SHOW CREATE USER analyst_ro` confirms `readonly = 1`,
  `max_memory_usage = 2000000000`, `max_execution_time = 30`, `max_result_rows = 10000`;
  `system.users` shows `auth_type = sha256_password` for `analyst_ro` and
  `plaintext_password` for `default`, and the grant is only `SELECT ON hw3.events`.
  In a fresh clock-hour window the usage went 0 → 100 (the three analytical queries plus the
  fill loop), and the next query as `analyst_ro` was refused with
  `Code: 201 ... Quota for user 'analyst_ro' for 3600s has been exceeded: queries = 101/100`
  (exit code 201). The same query as `default` in the same window returned 10,000,000, so the
  quota is per user as the hypothesis said. Connecting to `default` without the password fails
  with `AUTHENTICATION_FAILED`, which shows the password is really enforced (the client would
  otherwise pick it up from the container's `CLICKHOUSE_PASSWORD` environment).

### Part 3 — Redis

- `evicted_keys` went from 0 to **70** while the load was running and `used_memory` reached
  `64.00M` (100.0 % of `maxmemory`), so eviction really fired: 88,500 volatile keys were
  written, 70 were evicted, 88,425 remained. The 50 checkpoint keys (no TTL) were never
  evicted, as expected under `volatile-lru` (`TTL hw3:snapshot:0` = -1, `GET` still returns
  `client-0-state`).
- The limiter behaved as designed: 4,000 allowed / 8,000 denied for 200 clients × 20
  requests per window, and the single-client demo showed the boundary exactly at 20
  (requests 1-20 ALLOWED, 21-24 DENIED). Latency p50/p95/p99 = 0.486/0.961/2.186 ms at
  1,725 ops/s.
- **Durability:** the SHA-256 checksum of the checkpoint keys before the restart
  (`4c7159c58b2fd4096e0d2db40d75fb8f516fe4e7217e05ad024535673de75ddc`) is byte-for-byte
  identical to the checksum after `docker compose restart`, `aof_enabled = 1`,
  `aof_last_write_status = ok`, `aof_current_size` ≈ 18 MB, and the AOF was replayed on
  startup (`rdb_last_load_keys_loaded` shows the replay). The hypothesis about the checksum
  was confirmed. One sub-prediction was wrong: `evicted_keys` did not read 0 after the
  restart (it read 385), because loading a ~18 MB AOF passes through `maxmemory` again and
  eviction fires during the replay. That is also why `DBSIZE` after the restart is smaller
  than before it (88,275 vs 88,671): some expiring counters were evicted during loading.
- The fail-open trade-off of `volatile-lru` is visible in the numbers: a window counter can
  be evicted under memory pressure, so a client could get one extra request in a window. For
  this scenario that is cheaper than `noeviction`, which would have returned errors at exactly
  the moment the API is at its memory limit and would have put the durability proof at risk
  (the non-TTL snapshot keys would be evictable under `allkeys-lru`).

## Notes on the environment

- `scripts/render_screenshots.py` renders the captured transcripts with PIL/Consolas; the
  PNGs contain the captured text verbatim.
- `redis/load.py` uses only the standard library (a small RESP client), so it runs
  unchanged inside the `redis-load` container or on the host. The service is behind the
  `load` profile so that `docker compose up -d --wait` works even when the image cannot be
  pulled; start it with `docker compose run --rm redis-load`. On the machine where the
  screenshots were taken `python:3.12-slim` could not be pulled after five attempts
  (`auth.docker.io` request timeouts), so the load ran with the host Python 3.11.9 against
  the published port 6379 — the same script, the same output.
- The Hadoop image has Python 2.7, so the streaming scripts are Python 2/3 compatible and
  are invoked as `python <script>` through the distributed cache; the source files need a
  `# -*- coding: utf-8 -*-` line because Python 2 refuses a file containing a non-ASCII byte
  without a declared encoding.
- Two settings had to be pinned explicitly because the config directory is mounted read-only
  and the image's own default files are not visible: `HADOOP_MAPRED_HOME=/opt/hadoop` for the
  application master/map/reduce environments (otherwise the AM fails with
  `Could not find or load main class ...MRAppMaster`), and `mapreduce.client.submit.file.replication=3`
  so that the job resources uploaded to the YARN staging area use the same replication factor
  that `hdfs-site.xml` caps at 3. The YARN queues are also declared in the mounted
  `capacity-scheduler.xml` for the same reason.
- `dfs.namenode.heartbeat.recheck-interval=30000` is set so that a stopped DataNode is
  declared dead in about a minute and the UNDER_REPLICATED state is observable in a demo.
- Git Bash rewrites Unix-looking arguments, so the demo scripts export `MSYS_NO_PATHCONV=1`.