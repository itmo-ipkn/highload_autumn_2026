# HW3/4. Большие данные и NoSQL

### [Демо видео](https://drive.google.com/file/d/1kVftXeGynZu0212jBqLBwRLfALAq0guv/view?usp=sharing)

## Структура

```
task3/
├── map_reduce/              # Часть 1: HDFS + Hadoop Streaming
├── clickhouse/              # Часть 2: MergeTree, 10 млн строк, права
└── redis/                   # Часть 3: rate limiter на INCR+EXPIRE
```

## Требования

- Docker Desktop **с не менее 6 ГБ RAM** (Settings → Resources → Memory).
  HDFS + MapReduce в local mode не влезают в дефолтные ~3.8 ГБ.
- Python 3 с пакетом `redis` — только для нагрузочного теста Части 3.
- Порты: `9870`, `9001`, `9864–9866` (HDFS), `8123`, `9000` (ClickHouse),
  `6379` (Redis). Конфликтов между частями нет: HDFS RPC вынесен на `9001`.

## Часть 1 — Hadoop

[`map_reduce/README.md`](map_reduce/README.md).

## Часть 2 — ClickHouse
[`clickhouse/README.md`](clickhouse/README.md).

## Часть 3 — Redis

[`redis/README.md`](redis/README.md).

