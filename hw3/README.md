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
./demo.sh mapreduce without
```

**Гипотеза.** Mapper в обоих запусках выдаст по одной записи на событие. С combiner reducer должен получить меньше записей, потому что одинаковые типы суммируются заранее. Число записей на выходе mapper и итоговые суммы по типам должны совпадать.

Запустим `./demo.sh mapreduce with` на том же файле и сопоставим `Map output records`, `Reduce input records` и итоговые строки. Combiner сокращает число записей, которые поступают в reducer.

### Эксперимент с отказом

**Гипотеза.** Когда NameNode заметит остановку `dn3`, у каждого блока останется по две доступные копии вместо трех. Число недореплицированных блоков должно совпасть с общим числом блоков. SHA-256 файла и итоговые строки MapReduce должны совпасть с результатами до остановки. После запуска `dn3` с тем же томом ожидается ноль недореплицированных блоков.

Сохраним вывод `./demo.sh hdfs-health`, SHA-256 полного файла и итог MapReduce до остановки. Выполним `docker compose stop dn3` и дождемся появления under-replicated blocks, после чего повторим полное чтение файла и MapReduce. (сравним контрольную сумму SHA-256 и TSV с исходными) Вернем узел через `docker compose start dn3` и повторим fsck.

## ClickHouse

Поднимем ClickHouse, проверим `docker compose ps clickhouse`. HTTP доступен на порту 8123. Учебный пароль `default` по умолчанию `ddia_demo_admin`. При необходимости можно переопределить через `CLICKHOUSE_PASSWORD`.

```sh
docker compose up -d clickhouse
```

### Инициализация

`PARTITION BY toYYYYMM(event_time)` делит три месяца данных на месячные партиции. Это даст возможность пропускать целые месяцы в запросах с ограничением по датам. В `ORDER BY (event_type, event_time, user_id)` тип идет первым для запроса топа, который читает только `purchase`. Внутри типа события идут по времени. `user_id` упорядочивает события с одинаковыми типом и временем. Сортировка по ID сама по себе не ускоряет суммирование покупок по пользователям.

При старте с пустым томом ClickHouse применяет SQL из каталога init. Если ClickHouse уже запускался на предыдущем этапе с тем же томом, примените новый SQL вручную из корня `hw3`.

```sh
docker compose up -d clickhouse
docker compose exec -T clickhouse sh -c 'exec clickhouse-client --password "$CLICKHOUSE_PASSWORD" --multiquery' < clickhouse/init/01_schema.sql
```

На заполненном ранее томе выполняем `clickhouse/init/02_users.sql` той же командой для создания пользователя и проверим вход от `analyst_ro` с учебным паролем `ddia_demo_analyst`.

После обновления `docker-compose.yml` загрузка выполняется при старте. Если том остался от промежуточных этапов, то надо запустить `docker compose up -d clickhouse` и проверить `count()` в `events`. Применять `03_seed.sql` вручную только к пустой таблице. Healthcheck становится зелёным после появления 10 млн строк.

### Запросы

Команда `./demo.sh hourly` покажет количество событий каждого типа в каждом часовом бакете.

Команда `./demo.sh top` покажет десять пользователей с наибольшей суммой покупок. `./demo.sh quantiles` считает p50, p90 и p99 суммы по странам.

**Ожидаю для квантилей.** У `view` и `click` сумма равна нулю. Вместе они составляют большую часть событий. Поэтому ожидаю нулевой p50 в каждой стране и положительные p90 и p99.

## Redis

```sh
docker compose up -d redis
docker compose exec -T redis redis-cli PING
```

Весь рейтинг лежит в одном ключе `scores`. Если Redis вытеснит этот ключ, исчезнет весь рейтинг. Поэтому при текущем лимите выбрана политика `noeviction`.

```sh
./demo.sh redis-load
./demo.sh redis-top
```

После 20 000 обновлений ожидается 1000 участников.

**Гипотеза.** Если `WAITAOF` подтвердит запись на локальный диск, после перезапуска Redis с тем же томом топ-10 и число участников будут такими же, как до перезапуска.

```sh
docker compose exec -T redis redis-cli WAITAOF 1 0 5000
# Продолжать, если первое число в ответе WAITAOF — 1.
docker compose restart redis
./demo.sh redis-top
./demo.sh redis-config
```

Сохраняем топ-10 и число участников перед перезапуском и сравниваем их после запуска.
