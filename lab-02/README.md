# Лабораторная работа 02 — очередь событий на Kafka

## Структура проекта

```
docker-compose.yaml - compose файл с поднятием 3 kafka кластеров + 3 продюсеров + 3 консьюмеров
Dockerfile - сборка с помощью uv и kafka-python
env.defaults - файл с переменными
src/hw/ - исходные файлы
verify.py - скрипт для проверки
```

## Запуск

```bash
docker compose up -d
docker compose ps
docker compose logs --tail 20 consumer-2
```
# Удаление

```bash
docker compose  down -v
```

## Как работает verify

verify.py запускается внутри пода docker compose exec consumer-2 python /app/verify.py, читает приёмник и events.dlt и печатает:


```bash
docker compose exec consumer-2 python /app/verify.py
orbitiumnos  2026-11-27 21:05:55 UTC
sink записей: 3875 dlt записей: 75
  pod 1: proc=1176 dupl=0 dlt=21
  pod 2: proc=1524 dupl=0 dlt=27
  pod 3: proc=1175 dupl=0 dlt=25
проверка 1: 0 записей
проверка 2: 0 дублей
проверка 3: 0 записей
ИТОГ: PASS
```

## Переменные окружения

| Переменная | Значение | По умолчанию |
| --- | --- | --- |
| GITHUB_LOGIN | выводится первой строкой в verify | username |
| KEY_MODE | user_id (ключ сообщения = user_id) или none (без ключа, эксперименты 4.3/4.4) | user_id |
| PROCESSING_DELAY_MS | эмуляция работы на событие в консьюмере | 20 |
| EVENTS_PER_SEC | событий в секунду на один под-продюсер | 5 |
| USERS_PER_POD | сколько user_id владеет один под-продюсер | 50 |
| POD_INDEX | 1..3, задаётся каждому поду в compose (определяет диапазон user_id) | — |

## Проведение тестирования и экспериментов

### Проверка работы кластеров

docker-compose.yaml запускает три брокера apache/kafka:4.2.2 (broker-1,broker-2,broker-3) в
режиме KRaft: KAFKA_PROCESS_ROLES=broker,controller, один общий CLUSTER_ID, KAFKA_CONTROLLER_QUORUM_VOTERS=1@broker-1:9093,2@broker-2:9093,3@broker-3:9093

| Интерфейс | Listener | Advertised | Кто использует |
| --- | --- | --- | --- |
| внутри compose | `PLAINTEXT://0.0.0.0:9092` | `broker-N:9092` | продюсеры, консьюмеры |
| с хоста | `HOST://0.0.0.0:909N` (9091 / 9094 / 9095) | `localhost:909N` | хостовый CLI / хостовый python-клиент |

KAFKA_HEAP_OPTS="-Xmx512m -Xms256m" - ???
KAFKA_AUTO_CREATE_TOPICS_ENABLE=false

сервис init-topics создаёт топики

















```bash
docker compose exec broker-1 /opt/kafka/bin/kafka-topics.sh --describe --bootstrap-server broker-2:9092 --topic events
Topic: events   TopicId: rBmpP9crSfOIQhDj2rxZJg   PartitionCount: 3   ReplicationFactor: 3   Configs: min.insync.replicas=2
    Topic: events Partition: 0  Leader: 2  Replicas: 2,3,1  Isr: 2,3,1
    Topic: events Partition: 1  Leader: 3  Replicas: 3,1,2  Isr: 3,1,2
    Topic: events Partition: 2  Leader: 1  Replicas: 1,2,3  Isr: 1,2,3

docker compose exec broker-2 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server broker-1:9092 --topic events --from-beginning --max-messages 3
a
b
c
Processed a total of 3 messages
```


```bash
docker compose logs --tail 3 producer-1
... INFO pod 1 produced=34200 poison=673 (20.0 ev/s)
```

Каждый user_id сидит ровно на одной партиции (аффинность murmur2), и все три партиции получают поток сообщений

```bash
$ docker compose exec broker-1 /opt/kafka/bin/kafka-consumer-groups.sh --describe \
    --group events-processor --bootstrap-server broker-2:9092
GROUP            TOPIC   PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG  CONSUMER-ID
events-processor events  0          1404            1405            1    kafka-python-3.0.13-47005c3f-...
events-processor events  2          1125            1126            1    kafka-python-3.0.13-831f5ce6-...
events-processor events  1          1103            1103            0    kafka-python-3.0.13-7d9e539a-...

$ docker compose exec consumer-1 sh -c 'tail -3 /proc/1/fd/1'
... WARNING pod 1 attempt 3/3 for event 74287b95-... seq 25 failed: payload marked poison
... INFO pod 2 consumed=1600 poison=27 processed=1573 dup=0 dlt=27 (6.7 ev/s)
```

Все три консьюмера присоединились к группе, у каждого одна партиция, poison записи повторяются 3 раза и попадают в `events.dlt`.

# Эксперимент 1 — kill -9 одного пода-консьюмера

**Гипотеза до прогона:** под, убитый SIGKILL, не может выполнить никакой cleanup,
поэтому его партиции освободит Kafka, а не сам под. Последний офсет, закоммиченный
подом, — последнее *успешно записанное* событие (3.4), поэтому под, принявший
партицию, продолжит ровно с него: ничего не теряется, и, поскольку убитый под уже
успел закоммитить, принятия партиции с переигрыванием быть не должно. Строка `stats`
убитого пода остаётся на значениях его последней записи

Базовая линия (2026-11-28 18:30, по одной партиции на под; ~30 мин нагрузки):

```bash
consumer-1-1 | 2026-11-28 18:30:38,807 INFO pod 1 assigned: [TopicPartition(topic='events', partition=1)]
consumer-2-1 | 2026-11-28 18:30:38,807 INFO pod 2 assigned: [TopicPartition(topic='events', partition=0)]
consumer-3-1 | 2026-11-28 18:30:38,807 INFO pod 3 assigned: [TopicPartition(topic='events', partition=2)]

docker kill -s KILL lab-02-consumer-2-1          # 22:02:51 local
```

После ребалансировки два выживших пода отозвали партиции, закоммитили и забрали их заново:

```bash
consumer-1-1 | 2026-11-28 19:04:19,601 INFO Revoking previously assigned partitions {TopicPartition(topic='events', partition=1)} for group events-processor
consumer-3-1 | 2026-11-28 19:04:25,548 INFO Revoking previously assigned partitions {TopicPartition(topic='events', partition=2)} for group events-processor
consumer-3-1 | 2026-11-28 19:04:25,556 INFO Setting newly assigned partitions {TopicPartition(topic='events', partition=2)} for group events-processor
consumer-3-1 | 2026-11-28 19:04:25,556 INFO pod 3 assigned: [TopicPartition(topic='events', partition=2)]
consumer-1-1 | 2026-11-28 19:04:25,557 INFO Setting newly assigned partitions {TopicPartition(topic='events', partition=0), TopicPartition(topic='events', partition=1)} for group events-processor
consumer-1-1 | 2026-11-28 19:04:25,557 INFO pod 1 assigned: [TopicPartition(topic='events', partition=0), TopicPartition(topic='events', partition=1)]
consumer-1-1 | 2026-11-28 19:04:25,618 INFO pod 1 rebalance commit ok: [TopicPartition(topic='events', partition=1)]
consumer-3-1 | 2026-11-28 19:04:25,659 INFO pod 3 rebalance commit ok: [TopicPartition(topic='events', partition=2)]

$ docker compose exec broker-1 /opt/kafka/bin/kafka-consumer-groups.sh --describe --group events-processor --bootstrap-server broker-2:9092
GROUP            TOPIC   PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG     CONSUMER-ID
events-processor events  0          9449            12320           2871    kafka-python-3.0.13-4f811135-...  (pod 1)
events-processor events  1          8537            9020            483     kafka-python-3.0.13-4f811135-...  (pod 1)
events-processor events  2          9020            9335            315     kafka-python-3.0.13-ec6d6a83-...  (pod 3)
```

Verify после kill:

```bash
$ docker compose exec consumer-1 python /app/verify.py
orbitiumnos  2026-11-28 19:10:20 UTC
sink rows: 26518   dlt rows: 680
  pod 1: processed=8417 duplicates=0 dlt=189
  pod 2: processed=9194 duplicates=0 dlt=214   # заморожена: pod 2 умер в 22:02:51 local
  pod 3: processed=8908 duplicates=0 dlt=201
check 1 (no seq gaps, DLT explains the rest): 0 violations
check 2 (duplicates discarded by INSERT OR IGNORE): 0
check 3 (smaller seq written after a larger one): 0
RESULT: PASS
```

**Объяснение:** гипотеза подтвердилась. Партиция 0 (покойного пода) перешла к поду 1
и продолжила заполняться; pod 1 теперь владеет партициями 0 и 1. Ни пропусков `seq`,
ни нарушений порядка: принятие партиции началось ровно с закоммиченного офсета, так
что переигрывания тоже не было — `duplicates` остался 0. Единственный артефакт —
строка `stats` пода 2, остающаяся на счётчиках его последней записи (строка
перезаписывается целиком, поэтому убитый под теряет максимум одну строку счётчиков).
Новое наблюдение: когда три партиции обслуживают только два пода, под с двумя
партициями потребляет чуть медленнее суммарного входящего потока (каждое сообщение
заканчивается синхронным round-trip коммита), поэтому lag после принятия партиции
растёт вместо сокращения — партиция 0 прошла 2007 → 2871 за следующие 4 минуты.
Ничего не теряется, но два выживших пода не возвращают систему в прежний
устойчивый режим.

Деталь реализации, найденная в этом эксперименте: коммит внутри
`on_partitions_revoked` блокирующим `consumer.commit()` deadlock-ит координатора
(колбэк выполняется в собственном event loop координатора), и под умирает с
`KafkaError: User rebalance callback throws an error`. В листенере используется
`commit_async(...)`, поэтому в логах и появляются строки `rebalance commit ok`.

# Эксперимент 2 — остановлены два брокера из трёх

**Гипотеза до прогона:** у `events` стоит `replication-factor 3` и
`min.insync.replicas=2`. С одним оставшимся брокером записи `acks=all` нельзя
реплицировать на 2 реплики → ошибки `NotEnoughReplicas`; kafka-python повторяет их
внутри себя, так что продюсер создаёт backpressure вместо потери данных — пока
внутренний таймаут батча не выбросит записи. Консьюмеры должны продолжить работу:
они бутстрапятся ко всем трём хостам, и выжившего достаточно для чтения.

```bash
$ docker compose stop broker-2 broker-3

$ docker compose logs producer-1 | grep NotEnoughReplicas | tail -3   # 19:26:25
WARNING <Sender client_id=kafka-python-producer-1 transactional_id=None>: Got error produce response on topic-partition TopicPartition(topic='events', partition=1), retrying (inf attempts left): NotEnoughReplicasError
WARNING <Sender client_id=kafka-python-producer-1 transactional_id=None>: Got error produce response on topic-partition TopicPartition(topic='events', partition=2), retrying (inf attempts left): NotEnoughReplicasError
WARNING <Sender client_id=kafka-python-producer-1 transactional_id=None>: Got error produce response on topic-partition TopicPartition(topic='events', partition=0), retrying (inf attempts left): NotEnoughReplicasError

$ docker compose logs producer-2 | grep "send failed" | head -1   # 19:27:46
ERROR pod 2 send failed: KafkaTimeoutError: Expiring 1 record(s) for TopicPartition(topic='events', partition=1): 120000 ms has passed since batch creation | key=94 partition=1 event={'event_id': '1315f4a2-0264-457d-93a5-eab2d6aa3537', 'user_id': 94, 'type': 'purchase', 'seq': 323, 'produced_at': '2026-11-28T19:25:46+00:00', 'payload': {'pod': 2}}

$ docker compose logs consumer-3 | tail -3   # 19:25:48
ERROR <KafkaTCPTransport [172.18.0.3:9092<-33488]>: Abort (KafkaConnectionError: socket disconnected)
ERROR <KafkaConnection node_id=coordinator-2 broker_version=(4, 2) (disconnected)>: Connection lost: KafkaConnectionError: socket disconnected
INFO Updated metadata: ClusterMetadata(brokers: 1, topics: 1, coordinators: 1)
```

Консьюмеры деградировали как предсказано (один брокер остался, чтение продолжается),
а продюсеры замерли и затем, после 120-секундного таймаута батча kafka-python,
**отказались от буферизованных записей** и сообщили о каждой через errback
(требование 2.6).

Лидерство во время сбоя, зафиксированное напрямую через `kafka-topics.sh --describe`:

```bash
$ docker compose exec broker-1 /opt/kafka/bin/kafka-topics.sh --describe --topic events --bootstrap-server broker-1:9092
Topic: events   TopicId: 8GkEtDljQgifuB_DeZmzaA   PartitionCount: 3   ReplicationFactor: 3   Configs: min.insync.replicas=2
    Topic: events  Partition: 0  Leader: 1  Replicas: 3,1,2  Isr: 1  Elr: 2  LastKnownElr:
    Topic: events  Partition: 1  Leader: 1  Replicas: 1,2,3  Isr: 1  Elr: 2  LastKnownElr:
    Topic: events  Partition: 2  Leader: 1  Replicas: 2,3,1  Isr: 1  Elr: 2  LastKnownElr:
```

Выживший брокер (нода 1) принял лидерство на всех трёх партициях, но
`Isr: 1 < min.insync.replicas=2` — ровно то предусловие ошибок `NotEnoughReplicas`
выше. `Elr: 2` называет реплику, нарушившую обещание.

Брокеры подняты обратно в 22:29:40, пайплайн возобновляется:

```bash
$ docker compose up broker-2 broker-3
$ docker compose logs producer-1 | tail -1
INFO pod 1 produced=21400 poison=484 (5.0 ev/s)

$ docker compose exec broker-1 /opt/kafka/bin/kafka-consumer-groups.sh --describe --group events-processor --bootstrap-server broker-2:9092
GROUP            TOPIC   PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG
events-processor events  0          17178           24871           7693
events-processor events  1          16035           18378           2343
events-processor events  2          18885           18895           10
```

Verify после сбоя:

```bash
$ docker compose exec consumer-3 python /app/verify.py
orbitiumnos  2026-11-28 19:48:07 UTC
sink rows: 51370   dlt rows: 1252
  pod 1: processed=23540 duplicates=0 dlt=524
  pod 2: processed=9194 duplicates=0 dlt=214    # заморожена: убита в эксперименте 1
  pod 3: processed=18637 duplicates=0 dlt=428
check 1 (no seq gaps, DLT explains the rest): 1415 violations
  user 2 seq 362 is in neither the sink nor the DLT
  user 2 seq 363 is in neither the sink nor the DLT
  ...
check 2 (duplicates discarded by INSERT OR IGNORE): 0
check 3 (smaller seq written after a larger one): 0
RESULT: FAIL

$ docker compose logs producer-1 producer-2 producer-3 | grep -c "send failed"
712 + 685 + 833 = 2230
```

**Объяснение расхождения:** проверка 1 сообщает о 1415 пропусках, а продюсеры
записали 2230 неудачных отправок — это те же события (лишние 815 — это `seq` выше
максимального `seq`, до которого консьюмеры дошли для этого пользователя; проверку 1
такие не судят: когда три партиции обслуживают только два пода, они всё ещё
разбирали отставание в 7693 сообщения на партиции 0). То есть каждый пропуск — это
потеря **на стороне продюсера**: при ISR=1 < `min.insync.replicas=2` запись вообще
не попала в топик, и требование 2.6 делает это видимым в логе продюсера, а не тихой
потерей. На стороне консьюмеров не потеряно ничего: `duplicates` и проверка порядка
остались 0, и после возвращения брокеров пайплайн возобновился на полной скорости.
Продакшн-пайплайн закрыл бы эту дыру либо блокировкой продюсера до успешной отправки
(неограниченный backpressure), либо пересылкой неудачной записи в DLT; этот прогон
сохраняет более простой контракт — «пайплайн никогда не теряет событие *молча*».

**Где проходит граница 120 с:** тот же сбой, устроенный на 45 с вместо ~4 мин
(сразу после эксперимента 1, перед длинным), не теряет ничего — внутренний retry
kafka-python успевает раньше, чем истечёт батч:

```bash
$ docker compose stop broker-2 broker-3        # 22:11:38, обратно подняты в 22:12:25
$ docker compose logs producer-1 producer-2 producer-3 | grep -c "send failed"
0
```

Честный контракт этого пайплайна: **сбой короче таймаута батча продюсера (120 с)
поглощается backpressure и ничего не теряет**; длиннее — записи выбрасываются и
сообщаются о них (2.6), а `verify` показывает возникшие пропуски вместо того, чтобы
их прятать.

### 5.3 Эксперимент 3 — `KEY_MODE=none`

**Гипотеза до прогона:** без ключа kafka-python выбирает партицию на каждое
сообщение, поэтому события одного `user_id` распределяются по всем 3 партициям и
потребляются разными подами с разной скоростью. Порядок `seq` в пределах
пользователя тогда в приёмнике больше не сохраняется → проверка 3 обязана показать
нарушения порядка, а проверка 1 (пропуски) должна остаться чистой, потому что каждое
событие по-прежнему потребляется ровно один раз.

Свежий прогон с `KEY_MODE=none` (22:56 local):

```bash
$ docker compose exec consumer-2 python /app/verify.py
orbitiumnos  2026-11-28 19:55:59 UTC
sink rows: 3676   dlt rows: 108
  pod 1: processed=1241 duplicates=0 dlt=25
  pod 2: processed=1232 duplicates=0 dlt=30
  pod 3: processed=1203 duplicates=0 dlt=26
check 1 (no seq gaps, DLT explains the rest): 0 violations
check 2 (duplicates discarded by INSERT OR IGNORE): 0
check 3 (smaller seq written after a larger one): 232
RESULT: FAIL
```

```bash
$ docker compose exec consumer-2 python -c "
import sqlite3
c=sqlite3.connect('/data/sink.sqlite')
u={}
for uid,part in c.execute('SELECT user_id,partition FROM sink'): u.setdefault(uid,set()).add(part)
print('distinct user_ids:',len(u),' user_ids on >1 partition:',sum(1 for s in u.values() if len(s)>1))
"
distinct user_ids: 150  user_ids on >1 partition: 150
```

Рядом с прогоном с ключом (Этап 4, 4.6): проверка 3 дала **0** при
`KEY_MODE=user_id` и **232** при `KEY_MODE=none`; проверки 1 и 2 идентичны.

**Объяснение:** `KEY_MODE=user_id` даёт каждому пользователю стабильную партицию, а
внутри партиции офсеты следуют порядку `seq` продюсера, поэтому один под пишет
события пользователя по порядку. Без ключей аффинность теряется: `seq 7` может лежать
на партиции 2 (pod 3, опередил), а `seq 8` — на партиции 0 (pod 1, отстаёт), и
приёмник видит их в неправильном порядке. Ради именно этой гарантии порядка в лабе и
нужен ключ; число нарушений растёт вместе с тем, насколько неравномерно три пода
потребляют свои партиции
