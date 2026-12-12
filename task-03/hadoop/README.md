# Hadoop and MapReduce

## How to run

Build main containers
```
docker compose build
```

Build one-off containers
```
docker compose build \
  init \
  mapreduce \
  format-namenode \
  chown-datanode-volumes
```

Format namenode
```
docker compose --profile format run --rm format-namenode
```

Change datanode ownership
```
docker compose --profile chown run --rm chown-datanode-volumes
```

Run containers
```
docker compose up -d
```

Generate events (5-10 minutes)
```
docker compose --profile init run --rm init
```

## Blocks and data nodes
```
docker compose exec namenode hdfs fsck /data/events.csv -files -blocks -locations
```

`Number of data-nodes`: 3
`Total blocks (validated)`: 13

![Screenshot-1-1](./assets/1-1.png)

## MapReduce task

### Run the task without combiner
```
docker compose --profile mr run --rm \
  -e OUTPUT=/user/hadoop/mr-out-no-combiner \
  -e USE_COMBINER=0 \
  mapreduce
```

### Run the task wit combiner
```
docker compose --profile mr run --rm \
  -e OUTPUT=/user/hadoop/mr-out-combiner \
  -e USE_COMBINER=1 \
  mapreduce
```

Notes:
- `Map inout records` is the same for both runs.
- `Reduce input records` with combiner is 39 (3 event types * 13 blocks) because rows are pre-aggregated before the reduce stage.
- `BAD_RECORDS=2` as expected.
- Results are the same for integers and almost the same for floats.


![Screenshot-2-1](./assets/2-1.png)

## Disabled DataNode

Disable one DataNode and wait for 15 minutes.
The system will still work while we have at least one node.

```
docker compose stop datanode2
```

Run report
```
docker compose exec namenode hdfs fsck /data/events.csv -files -blocks -locations
```
`Under-replicated blocks`: 13

Restore DataNode and wait for 2 minutes
```
docker compose start datanode2
```

Run report again
```
docker compose exec namenode hdfs dfsadmin -report
docker compose exec namenode hdfs fsck /data/events.csv -files -blocks -locations
```
`Under-replicated blocks`: 0

Notes:
- Once a data node is disabled, the number of under-replicated blocks becomes non-zero. File read and MapReduce task still work.
- Once the data node is restored, the number of under-replicated blocks equals to zero.

![Screenshot-3-1](./assets/3-1.png)
