# HW3/4 · Большие данные и NoSQL

## Hadoop

Запускаем NameNode.

```sh
docker compose up -d namenode
docker compose exec -T namenode hdfs getconf -confKey fs.defaultFS
```
Для опыта выбрал блок на 16 мегабайт. Репликация 3 при трёх DataNode дает по копии каждого блока на каждом узле. При остановке одного узла должны остаться две копии.

Запускаем HDFS с регистрацией трех DataNode.

```sh
docker compose up -d
docker compose exec -T namenode hdfs dfsadmin -report -live
```

### Данные

Добавили генератор, который печатает CSV в stdout.

```sh
awk -f hadoop/generate.awk | wc -c
```
