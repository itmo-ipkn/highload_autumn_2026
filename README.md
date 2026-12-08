# Hadoop, ClickHouse и Redis: стенд для больших данных

Три независимых стенда в одном репозитории: распределённое хранение с MapReduce-задачей,
колоночная аналитическая СУБД и in-memory хранилище. Каждый раздел самодостаточен:
что развёрнуто, почему выбраны такие параметры, как проверить результат.

Всё поднимается одной командой `docker compose up -d`: начальная настройка
(каталоги в HDFS, формат NameNode, загрузка данных) выполняется одноразовыми
init-сервисами, а не вручную.

## 1. Запуск

Нужны Docker 24+ (Compose v2) и ~4 ГБ свободной памяти.

```bash
cp .env.example .env        # только для частей 2 и 3
docker compose up -d
```

Датасет для MapReduce-задачи (230 МБ) в git не хранится: его генерирует сервис
`data-generate` при каждом `up`, если файла ещё нет.
Пересоздать принудительно: `docker compose run --rm data-generate`.

Проверить, что всё поднялось:

```bash
docker compose ps -a --format '{{.Service}} | {{.Status}}'
```

NameNode UI: <http://127.0.0.1:9870/>

Остановка: `docker compose down` (данные сохраняются), `docker compose down -v`
удаляет тома вместе с HDFS.

## 2. Hadoop и MapReduce

### 2.1 Что развёрнуто

| Компонент | Реализация |
|---|---|
| HDFS | 1 NameNode + 3 DataNode, образ `apache/hadoop:3.5.0` |
| Конфиги | `hadoop/conf/{core-site,hdfs-site}.xml`, монтируются файлами |
| Подготовка | `volumes-init` (chown томов), `namenode-format`, `hdfs-dirs` |
| Данные | `data-generate` (230 МБ) → `hdfs-upload` в `/data/events.csv` |
| MapReduce | Hadoop Streaming, mapper/reducer на C++20, local mode |
| Задачи | `mapreduce-job` (без combiner), `mapreduce-job-combiner` |

Особенности реализации:

- **MapReduce в local mode** (`mapreduce.framework.name=local`): без YARN задача
  исполняется в одном JVM, разбивая вход на сплиты по блокам HDFS. Распределено
  только хранение.
- **Конфиги монтируются файлами**, а не каталогом: иначе заменились бы штатные
  `hadoop-env.sh` и `log4j.properties` из образа.
- **`user: "0:0"` только в `volumes-init`**: тома создаются от root, а Hadoop
  в образе работает от uid 1001, поэтому владельца нужно переписать один раз.

Параметры и их источники:

| Параметр | Значение | Почему | Источник |
|---|---|---|---|
| `fs.defaultFS` | `hdfs://namenode:8020` | без него клиент ходит в локальный диск (`file:///`) | [core-default.xml](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-common/core-default.xml#fs.defaultFS) |
| `dfs.replication` | 3 | столько копий блока нужно, чтобы отказ одной ноды не стоил данных | [hdfs-default.xml](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/hdfs-default.xml#dfs.replication) |
| `dfs.blocksize` | 33 554 432 (32 МиБ) | при дефолтных 128 МиБ файл дал бы 2 блока | [hdfs-default.xml](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/hdfs-default.xml#dfs.blocksize) |
| `dfs.namenode.name.dir` | `/data/namenode` | дефолт `${hadoop.tmp.dir}` = `/tmp`, а он умирает с контейнером | [hdfs-default.xml](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/hdfs-default.xml#dfs.namenode.name.dir) |
| `dfs.datanode.data.dir` | `/data/datanode` | то же для блоков | [hdfs-default.xml](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/hdfs-default.xml#dfs.datanode.data.dir) |
| `dfs.namenode.heartbeat.recheck-interval` | 10 000 мс | лабораторное послабление, см. 2.4 | [hdfs-default.xml](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/hdfs-default.xml#dfs.namenode.heartbeat.recheck-interval) |
| `dfs.heartbeat.interval` | 1 с | то же | [hdfs-default.xml](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/hdfs-default.xml#dfs.heartbeat.interval) |

### 2.2 Данные

Генератор `src/gen_csv.cpp` (C++20, без зависимостей) пишет CSV
`event_id,user_id,type,produced_at,amount`:

- 5 000 000 строк, 230 138 997 байт (230.1 МБ = 219.4 МиБ);
- пять типов с весами 60/25/10/4/1 %: `view`, `click`, `add_to_cart`, `purchase`, `refund`;
- `amount` = 0 для `view` и `click`, иначе 0.00–499.99;
- в тексте: МБ = 10⁶ байт, МиБ = 2²⁰ байт — блоки и объёмы HDFS считаются в МиБ;
- **15 062 битых строк (0.30 %)** трёх видов: обрезанные (5 010), `amount=abc`
  (5 013), `produced_at=not-a-date` (5 039) — они нужны для счётчика в MapReduce.

Загрузка: `hdfs dfs -put` в init-сервисе `hdfs-upload`. Файл режется на **7 блоков**
(6 × 32 МиБ и хвост 27.5 МиБ), каждый — в трёх репликах:

```text
/data/events.csv 230138997 bytes, replicated: replication=3, 7 block(s):  OK
0. ... len=33554432 Live_repl=3 [172.19.0.6, 172.19.0.5, 172.19.0.4]
...
Status: HEALTHY, Under-replicated blocks: 0
```

`hdfs fsck /data/events.csv -files -blocks -locations` — 7 блоков, у каждого по три
реплики на разных DataNode:

![fsck: 7 блоков, у каждого 3 реплики](docs/img/part1-fsck.png)

### 2.3 MapReduce: mapper и reducer

Контракт Streaming: одна строка = одна запись, ключ и значение разделены табуляцией.

| Этап | Вход | Выход |
|---|---|---|
| mapper | `1,79655,view,2026-09-12T05:59:23Z,0.00` | `view⇥1⇥0.00` |
| combiner | пары одной map-задачи | `view⇥425310⇥0.00` |
| reducer | пары всех задач, отсортированные | `view⇥2989118⇥0.00` |

Два решения, которые стоит отметить:

- **Значение — `1` и `amount`**, а не только сумма. Благодаря этому формат входа
  и выхода совпадает на всех этапах, и **тот же бинарник работает combiner'ом**.
- **Битые строки считаются счётчиком** через `reporter:counter:CSV,Broken lines,1`
  в stderr: это единственный способ передать свой Counter из Streaming-программы.
  Проверка строгая: 5 полей, `amount` целиком число, `produced_at` совпадает с
  маской `dddd-dd-ddTdd:dd:ddZ`.

Счётчики двух прогонов (файл 5 000 000 строк) снимаются одной командой
`./scripts/show-counters.sh`:

| Счётчик | Без combiner | С combiner |
|---|---|---|
| Map input records | 5 000 000 | 5 000 000 |
| Map output records | 4 984 938 | 4 984 938 |
| Combine input records | 0 | 4 984 938 |
| Combine output records | 0 | 35 |
| Reduce input records | 4 984 938 | **35** |
| Reduce shuffle bytes | 76 761 313 | **910** |
| `CSV / Broken lines` | 15 062 | 15 062 |
| Reduce output records | 5 | 5 |

`Map output records` не меняется: combiner работает после маппера. `Reduce input records`
падает в 142 000 раз, потому что каждая из 7 map-задач отдаёт не ~700 тысяч пар,
а 5 итогов по типам (5 × 7 = 35). По сети едет 910 байт вместо 73.2 МиБ (76 761 313 байт — столько печатает счётчик). Результат
идентичен — сложение ассоциативно, поэтому промежуточная агрегация корректна.

Результат (`hdfs dfs -cat /out/no-combiner/part-00000`):

```text
add_to_cart	498863	124702921.82
click	1246692	0.00
purchase	199872	49864237.83
refund	50393	12613367.68
view	2989118	0.00
```

Сумма счётчиков 4 984 938 + 15 062 битых = 5 000 000 — ни одна строка не потеряна.

Счётчики обоих прогонов рядом (`./scripts/show-counters.sh`):

![счётчики MapReduce с combiner](docs/img/part1-combiner.png)

### 2.4 Отказ DataNode

**Гипотеза (записана до эксперимента).** После `docker compose stop datanode2`
кластер заметит потерю ноды не сразу: NameNode объявляет DataNode мёртвым через
`2 × dfs.namenode.heartbeat.recheck-interval + 10 × dfs.heartbeat.interval`.
С дефолтными значениями это **630 секунд**, поэтому в лаборатории тайм-аут уменьшен
до `2 × 10 с + 10 × 1 с = 30 секунд` (в продакшене так не делают — растёт нагрузка
на NameNode).

После истечения тайм-аута каждый из 7 блоков потеряет ровно одну реплику:
`Live_repl=2`, `Under-replicated blocks: 7`. Чтение продолжится — у каждого блока
остаются две копии. Задание MapReduce тоже выполнится: клиент HDFS сам выберет живые
реплики, но новые выходные блоки запишутся в двух копиях и попадут в under-replicated.
После возврата ноды NameNode досоздаст копии, и `fsck` вернётся к `Status: HEALTHY`.

**Наблюдения.** Опыт на чистом HDFS: в кластере 7 блоков — только датасет. Через 40 секунд после `docker compose stop datanode2`
отчёт показал `Live datanodes (2)` и `Under replicated blocks: 7`. `fsck` по файлу: у всех
7 блоков `Live_repl=2`, `Status: HEALTHY`, `Missing blocks: 0` — данные целы.

Чтение при двух живых нодах работает: `hdfs dfs -cat /data/events.csv | wc -l` вернул
5 000 000 строк. Задача MapReduce при мёртвой ноде завершилась успешно с теми же
счётчиками (`Reduce input records=4984938`, `Broken lines=15062`, `Reduce output records=5`).
Её выходной блок записался в двух копиях — недореплицированных блоков стало 8.

После `docker compose start datanode2` примерно через 10 секунд: `Live datanodes (3)`,
`Under replicated blocks: 0`, `Status: HEALTHY`.

**Расхождения с гипотезой.** Нет: гипотеза предсказала 7 недореплицированных блоков,
`Live_repl=2` и автоматическое восстановление после возврата ноды — всё подтвердилось.

**Вывод.** `dfs.replication=3` переживает отказ одной ноды без потери данных: чтение,
вычисления и запись продолжаются. Запись при этом деградирует до двух копий, и после
возврата ноды NameNode досоздаёт третью автоматически, без ручных команд.

`fsck` при остановленной ноде и после восстановления:

![fsck при остановленном DataNode](docs/img/part1-datanode.png)

После возврата ноды — третья реплика восстановлена, `Under-replicated blocks: 0`:

![fsck после восстановления репликации](docs/img/part1-datanode-recovered.png)

## 3. ClickHouse

_(в работе)_

## 4. Redis

_(в работе)_

## 5. Ограничения

- MapReduce работает в **local mode**: семь map-задач выполняются последовательно в
  одном JVM. Параллельного исполнения по нодам и data locality нет — только
  распределённое хранение.
- Тайм-ауты heartbeat уменьшены (см. 2.4) — это лабораторное значение.
- Данные для MapReduce-задачи (230 МБ) не хранятся в git: их создаёт сервис `data-generate`.

## 6. Структура репозитория

```text
src/gen_csv.cpp            генератор CSV для HDFS
src/mapper.cpp             mapper Hadoop Streaming (CSV -> type/1/amount)
src/reducer.cpp            reducer и он же combiner
docker/hadoop.Dockerfile   образ Hadoop + бинарники для MapReduce-задач
hadoop/conf/               core-site.xml, hdfs-site.xml
hadoop/scripts/            format-namenode.sh (формат один раз)
compose.yaml               HDFS-кластер, init-сервисы, задачи MapReduce
scripts/show-counters.sh   счётчики двух прогонов MapReduce для сравнения
docs/img/                  скриншоты для README
```
