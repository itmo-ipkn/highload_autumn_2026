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

Контейнер `hdfs-init` ждет три DataNode и наличие возможности записи и загружает CSV при первом запуске.

```sh
docker compose up -d
docker compose logs hdfs-init -f
```

Когда init завершен, проверяем блоки и реплики.

```sh
./demo.sh hdfs-health
```

### Mapper

Проверим на двух покупках и одной битой строке формат пар и сообщение счетчика в stderr.

```sh
printf '%s\n' '1,10,purchase,2026-11-27T00:00:00Z,12.34' '2,10,purchase,2026-11-27T00:00:00Z,5.00' 'broken' | awk -f hadoop/mapper.awk
```

### Reducer

Проверим соедините mapper и reducer через сортировку. Для двух покупок ожидаем `purchase 2 1734`.

```sh
printf '%s\n' '1,10,purchase,2026-11-27T00:00:00Z,12.34' '2,10,purchase,2026-11-27T00:00:00Z,5.00' 'broken' \
  | awk -f hadoop/mapper.awk | LC_ALL=C sort | awk -f hadoop/sum.awk
```

### Запуск задачи

Запустим задачу на полном файле. В результате должны получиться пять типов событий и три пропущенные строки.

```sh
./demo.sh mapreduce
```

**Гипотеза.** Mapper в обоих запусках выдаст по одной записи на событие. С combiner reducer должен получить меньше записей, потому что одинаковые типы суммируются заранее. Число записей на выходе mapper и итоговые суммы по типам должны совпадать.

Запустим `./demo.sh mapreduce with` на том же файле и сопоставим `Map output records`, `Reduce input records` и итоговые строки. Combiner сокращает число записей, которые поступают в reducer.
