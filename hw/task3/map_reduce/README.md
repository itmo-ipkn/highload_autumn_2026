# Часть 1. Hadoop и MapReduce

## Запуск

```bash
cd map_reduce
docker compose up -d --build
docker compose logs -f hdfs-init   # ждать "HDFS initialization complete"
```

Состав: 1 NameNode + 3 DataNode + `data-gen` (генерирует CSV) + `hdfs-init`
(загружает CSV в HDFS). `dfs.replication=3`, `dfs.blocksize=33554432` (32 МиБ).

## 1. HDFS

```bash
docker exec namenode hdfs fsck /hdfs/data/events.csv -files -blocks -locations
```

![fsck](images/01_fsck.png)
Файл разбился на 14 блоков: 13 полных по 32 МиБ + последний 32 526 904 байта.

Реплики каждого блока лежат на трёх DataNode — 172.23.0.2:9866, 172.23.0.4:9866, 172.23.0.5:9866 (у всех блоков Live_repl=3, Average block replication: 3.0).

## 2. Данные

```bash
docker exec namenode hdfs dfs -ls -h /hdfs/data
```

## 3. MapReduce-задача

Без combiner:
```bash
docker exec namenode bash /scripts/run_mr.sh nocombiner 2>&1 \
  | awk '/Counters: [0-9]+$/{buf=""} {buf=buf $0 "\n"} END{printf "%s", buf}'
```

С combiner:
```bash
docker exec namenode bash /scripts/run_mr.sh combiner 2>&1 \
  | awk '/Counters: [0-9]+$/{buf=""} {buf=buf $0 "\n"} END{printf "%s", buf}'
```

Счётчик битых строк:
```bash
docker cp data/broken_sample.csv namenode:/tmp/
docker exec namenode hdfs dfs -put -f /tmp/broken_sample.csv /hdfs/data/broken_sample.csv
docker exec namenode bash /scripts/run_mr.sh combiner /hdfs/data/broken_sample.csv /hdfs/output_broken 2>&1 \
  | awk '/Counters: [0-9]+$/{buf=""} {buf=buf $0 "\n"} END{printf "%s", buf}' \
  | grep -E 'BrokenLines|count=|=== RESULT|refund|view'
```

![b_lines](images/02_broken_lines.png)

## 4. Combiner: сравнение счётчиков

| Счётчик | Без combiner | С combiner |
|---------|-------------:|-----------:|
| `Map output records` | 8 601 600 | 8 601 600 |
| `Combine input records` | 0 | 8 601 600 |
| `Combine output records` | 0 | 70 |
| `Reduce input records` | 8 601 600 | 70 |
| `Reduce output records` | 5 | 5 |

mapper выдаёт по записи на каждую строку — `Map output records`
одинаков. Combiner — локальный reducer на map-стороне: он суммирует записи с
одним ключом до shuffle. 14 map × 5 типов = 70 записей вместо 8 601 600,
поэтому `Reduce input records` падает с 8 601 600 до 70, а результат тот же.

#### nocombiner
![nocombiner](images/03_nocombiner.png)

#### combiner
![combiner](images/04_combiner.png)


## 5. Остановка DataNode

**Гипотеза:** при replication=3 и трёх DataNode остановка одного оставит у каждого
блока 2 живые реплики → `fsck` покажет 14 under-replicated блоков и
`Average block replication: 2.0`. Чтение и MapReduce продолжат работать (хватит
одной реплики каждого блока). После возврата узла replication вернётся к 3.


```bash
docker exec namenode hdfs dfsadmin -report | grep -E 'Live datanodes|Under replicated'


docker stop datanode1
sleep 40
docker exec namenode hdfs fsck /hdfs/data/events.csv
docker exec namenode hdfs dfsadmin -report | grep -E 'Live datanodes|Under replicated'

docker exec namenode bash -c 'hdfs dfs -cat /hdfs/data/events.csv | head -3'
docker exec namenode bash /scripts/run_mr.sh combiner /hdfs/data/events.csv /hdfs/output_dn_down


docker start datanode1
sleep 30
docker exec namenode hdfs fsck /hdfs/data/events.csv
```

![datanode](images/05_exp_datanode.png)
![datanode](images/06_exp_datanode.png)

