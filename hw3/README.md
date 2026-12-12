# HW3/4 · Большие данные и NoSQL

## Hadoop

Запускаем NameNode.

```sh
docker compose up -d namenode
docker compose exec -T namenode hdfs getconf -confKey fs.defaultFS
```
