# HW3. Большие данные и NoSQL

[Задание](https://docs.google.com/document/d/1GouqK7LSYR5RxrgpPWYzuZyqds0a7Wz8OBEclJGbNew/edit) · [Инструкция по запуску и проверке](docs/hadoop.md)

## Часть 1. Hadoop и MapReduce

Поднял один NameNode и три DataNode через Docker Compose.
Репликация — **3**, размер блока — **32 МиБ**. Такой размер позволяет разбить
файл на несколько блоков и получить небольшой отчёт `fsck`.

Запуск из корня проекта:

```bash
docker compose -f hadoop/docker-compose.yml up -d --build
docker compose -f hadoop/docker-compose.yml logs -f hdfs-init
```

Дальше нужно дождаться завершения `hdfs-init` с кодом 0.

### 1. Генерация и загрузка файла

Генератор на Go создаёт CSV с полями `event_id, user_id, type, produced_at, amount`.
Init-сервис сам создаёт каталоги и загружает файл в HDFS.

Размер файла — **209 715 218 байт** (чуть больше 200 МиБ), количество строк — **4 300 912**.

### 2. Блоки и реплики

Проверил файл через `hdfs fsck -files -blocks -locations`.
Получилось **7 блоков**, у каждого по **3 реплики** на разных DataNode.

![Блоки и расположение реплик](docs/images/hadoop/h-1.png)

### 3. MapReduce и битые строки

Задача на Go через Hadoop Streaming считает количество событий и сумму `amount`
по каждому типу. Суммы считаются в целых копейках.
Битые строки пропускаются и учитываются в Counter `Events.BadRows`: их **430**.

Вычисления выполняются через LocalJobRunner, данные читаются из распределённого HDFS.

### 4. Сравнение с combiner и без него

```bash
docker compose -f hadoop/docker-compose.yml run --rm mapreduce /opt/lab/scripts/run-job.sh both
```

| Счётчик | Без combiner | С combiner |
| --- | ---: | ---: |
| Map output records | 4 300 482 | 4 300 482 |
| Combine input records | 0 | 4 300 482 |
| Combine output records | 0 | 35 |
| Reduce input records | 4 300 482 | 35 |
| Events.BadRows | 430 | 430 |

`Map output records` считается до combiner, поэтому не меняется.
Combiner складывает промежуточные результаты по типам: вместо отдельных событий
reducer получает частичные итоги. В этом запуске получилось 35 записей:
семь map-задач по пять типов событий. Итоговые количества и суммы совпали.

![Счётчики с combiner и без него](docs/images/hadoop/h-2.png)

### 5. Остановка DataNode

**Гипотеза до эксперимента:** после остановки одного узла останутся две копии
каждого блока, поэтому чтение и MapReduce продолжат работать.
После возвращения узла снова будут доступны три копии.

Остановил `datanode3`. Получил **7 under-replicated blocks**, средняя репликация
снизилась до **2.0**, потерянных блоков — **0**.

![Блоки после остановки DataNode](docs/images/hadoop/h-3.1.png)

Полное чтение файла прошло успешно, SHA-256 совпал.

![Чтение файла при остановленном DataNode](docs/images/hadoop/h-3.2.png)

MapReduce тоже завершился успешно, суммы и `BadRows=430` остались прежними.

![MapReduce при остановленном DataNode](docs/images/hadoop/h-3.3.png)

В сохранённом проверочном прогоне после возвращения узла репликация
восстановилась до **3.0**, under-replicated blocks — **0**.

**Вывод:** гипотеза подтвердилась. Для чтения нужна доступная копия каждого
блока; большинство DataNode само по себе не требуется.

## Часть 2. ClickHouse

Пока не выполнена.

## Часть 3. Redis

Пока не выполнена.
