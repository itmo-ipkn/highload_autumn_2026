# TASK 2. Kafka

## How to run

Build and run containers:
```
docker compose build
docker compose up -d
```

Run CLI-script "verify":
```
docker compose --profile tools run --rm verify
```

Example of the expected result:
```
Users tracked: 30

Secondary sends skipped (deduplication): 0
Out-of-order sink writes (smaller seq after larger): 0

Seq gaps (missing from both sink and dlt):
none

OK: no seq gaps
```

## Experiments

### 1. Disabled consumer

Once we disable one consumer, initially we will see a LAG spike for one partition.
Then this partition will be picked up by another consumer and the spike will eventually disappear.

Look at the normal state:
```
docker compose exec broker-1 /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server broker-1:9092 \
  --describe --group events-processor
```

Disable one consumer
```
docker compose kill -s SIGKILL consumer-2
```

Run the first command and "verify" again to see the result as on the screenshot below:
- Spike in LAG for one partition.
- Then this partition is picked up by another consumer.
- No duplicates or seq gaps.

![Experiment-1-1](./assets/1-1.png)
![Experiment-1-2](./assets/1-2.png)

### 2. Disabled brokers

Once we disable one broker, we will see a short outage, then a new leader will be selected for a partition that lost its leader.

Once we disable another broker, the remaining broker will not be able to continue (because we use `min.insync.replicas=2`).

Look at the normal state:
```
docker compose exec broker-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server broker-1:9092 \
  --describe \
  --topic events
```

Disable one broker:
```
docker compose kill -s SIGKILL broker-3
```

The system will still be available.
One partition will get a new leader.

Disable another broker:
```
docker compose kill -s SIGKILL broker-2
```

The system will stop being available because we require at least two insync replicas.

Restore one broker:
```
docker compose up -d broker-3
```

The system will be restored.
It will take some time to process the LAG created by buffered events.

![Experiment-2-1](./assets/2-1.png)

![Experiment-2-2](./assets/2-2.png)

### 3. `KEY_MODE=none`

If we use `none` instead of `user_id` for `KEY_MODE`, event can be sent to any partition and processed in a wrong order. 

Set `KEY_MODE=none` in .env.

Build and run containers:
```
docker compose build
docker compose up -d
```

Run CLI-script "verify":
```
docker compose --profile tools run --rm verify
```

Run a SQL query:
```
docker compose exec postgres psql -U kafka -d kafka -c " 
SELECT user_id, partition, count(*)
FROM sink
WHERE user_id = 'user-p0-0'
GROUP BY 1, 2
ORDER BY 2;
"
```

We can see that events for the same user were split across all partitions.
Since partitions are consumed independently in parallel, new events may be written faster than old ones.

![Experiment-3](./assets/3.png)

