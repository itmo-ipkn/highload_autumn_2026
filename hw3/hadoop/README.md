# HDFS + Go MapReduce Job

## Summary

- HDFS: 1 NameNode и 3 DataNode с отдельными persistent volumes
- Репликация HDFS: 3 копии каждого блока
- YARN ResourceManager для управления вычислительными задачами
- NodeManager для запуска MapReduce-контейнеров
- Hadoop Streaming для запуска Go mapper, combiner и reducer
- Одноразовый init-сервис для генерации CSV и загрузки файла в HDFS
- JobHistory Server для просмотра истории MapReduce jobs

## Запуск

```bash
# Сборка
docker compose up -d --build

# Проверка сервисов и регистрации трёх DataNode
docker compose ps
docker compose exec namenode hdfs dfsadmin -report

# Init-сервис должен завершиться с кодом 0.
docker compose logs init-hdfs

# safe mode должен быть OFF
docker compose exec namenode hdfs dfsadmin -safemode get

# проверка возможности чтения файла из HDFS и определение его фактического размера в байтах.
docker compose exec namenode bash -lc 'hdfs dfs -cat /data/events/events.csv | wc -c'
# проверка содержимого CSV-файла, загруженного в HDFS.
docker compose exec namenode bash -lc 'hdfs dfs -cat /data/events/events.csv | head -n 10'
```

## 1. HDFS: количество блоков и DataNode locations

Команда из задания:

```bash
# проверка целостности файла и физического размещения его блоков в HDFS
docker compose exec namenode hdfs fsck /data/events/events.csv -files -blocks -locations

# Фактический размер, blocksize и replication.
docker compose exec namenode hdfs dfs -stat 'path=%n bytes=%b block_size=%o replication=%r' /data/events/events.csv
```
![Скриншот 1](screenshots/1_hdfs_fsck.png)

## 2. Go MapReduce

Реализация находится в `cmd/mapper`, `cmd/combiner`, `cmd/reducer`.

### Контракт промежуточных данных

Mapper читает строки CSV из `stdin`. Проверяются:

1. 5 колонок: `event_id,user_id,type,produced_at,amount`;
2. `event_id` и `user_id` — целые числа;
3. `type` - один из: "PAGE_VIEW", "BUTTON_CLICK", "SEARCH", "FORM_SUBMIT", "DOWNLOAD"
4. `produced_at`- RFC3339 timestamp;
5. `amount` - приводится к `math/big.Rat`

### Запуск с комбайнером и без него

Примечание. Если при первом запуске MapReduce-задачи возникает ошибка "Name node is in safe modeЭ, повторите запуск задачи после выхода NameNode из Safe Mode.
Проверить состояние можно командой:

```bash
docker compose exec namenode hdfs dfsadmin -safemode get
```
Запускать задачу следует после появления сообщения Safe mode is OFF.

```bash

# удалить результаты, если был запуск
docker compose run --rm -T job hdfs dfs -rm -r -f /results/counter-debug

# запуск без комбайнера
docker compose run --rm -T job bash -c '
hadoop jar /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.5.0.jar \
  -D mapreduce.job.reduces=1 \
  -files /opt/go/bin/mapper,/opt/go/bin/reducer \
  -input /data/events/events.csv \
  -output /results/counter-debug \
  -mapper ./mapper \
  -reducer ./reducer
'

# удалить результаты, если был запуск
docker compose run --rm -T job hdfs dfs -rm -r -f /results/counter-debug-combiner

# запуск с комбайнером
docker compose run --rm -T job bash -c '
hadoop jar /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.5.0.jar \
  -D mapreduce.job.reduces=1 \
  -files /opt/go/bin/mapper,/opt/go/bin/combiner,/opt/go/bin/reducer \
  -input /data/events/events.csv \
  -output /results/counter-debug-combiner \
  -mapper ./mapper \
  -combiner ./combiner \
  -reducer ./reducer
'
```

![Скриншот 2](screenshots/2_map_reduce_results_with_combiner.png)

Количество `Map output records` одинаково в обоих запусках, поскольку этот счётчик учитывает записи, сформированные Mapper до локальной агрегации. При использовании Combiner количество `Reduce input records` уменьшилось до 35 за счет предварительной агрегации данных по ключу до передачи результатов Reducer через Shuffle. Количество некорректных записей в обоих запусках одинаковое — 398. Оба запуска сформировали по 5 итоговых записей — по одной для каждого типа события. Результаты агрегации с Combiner и без него совпадают.

## 3. Отказ одного DataNode и восстановление

### Гипотеза до эксперимента

При `dfs.replication=3` и трёх DataNode остановка одного узла должна привести к следующему:
- Будут доступны только две DataNode, каждый блок файла будет иметь две доступные реплики вместо требуемых трех
- `Under-replicated blocks` покажет 7, так как файл разбит на 7 блоков и не доступна 1 реплика
- Чтение всего файла и Hadoop Streaming job должны завершиться успешно
- после запуска прежнего DataNode с тем же persistent volume HDFS должен восстановить третью реплику каждого блока, и `Under-replicated blocks` вернется к нулю

### Запуск эксперимента

```bash
docker compose exec namenode hdfs fsck /data/events/events.csv \
  -files -blocks -locations

docker compose stop datanode-1

docker compose exec namenode hdfs fsck /data/events/events.csv \
  -files -blocks -locations

# удалить результаты, если был запуск
docker compose run --rm -T job hdfs dfs -rm -r -f /results/counter-debug-combiner

docker compose run --rm -T job bash -c '
hadoop jar /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.5.0.jar \
  -D mapreduce.job.reduces=1 \
  -files /opt/go/bin/mapper,/opt/go/bin/combiner,/opt/go/bin/reducer \
  -input /data/events/events.csv \
  -output /results/counter-debug-combiner \
  -mapper ./mapper \
  -combiner ./combiner \
  -reducer ./reducer
'

docker compose start datanode-1

docker compose exec namenode hdfs fsck /data/events/events.csv \
  -files -blocks -locations
```

![Скриншот 3](screenshots/3_state_1_node_stopped.png)

результат выполнения тот же что и в
![Скриншот 2](screenshots/2_map_reduce_results_with_combiner.png)
