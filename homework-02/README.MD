# HW2/3. Очередь Kafka

Модельная система генерации и обработки пользовательских событий на Kafka. Сообщения доставляются с семантикой at-least-once, повторные записи отсекаются по `event_id`, а ядовитые события после трех попыток отправляются в dead letter topic.

## Стек

- Apache Kafka 4.1.0, три брокера в режиме KRaft;
- Python 3.12 и `confluent-kafka`;
- PostgreSQL 17 в качестве общего sink;
- Docker Compose для запуска всех компонентов.

## Архитектура

Каждый продюсер обслуживает собственный диапазон пользователей:

| Продюсер     | Диапазон `user_id`            |
| ------------ | ----------------------------- |
| `producer-1` | `user-000000` … `user-000099` |
| `producer-2` | `user-000100` … `user-000199` |
| `producer-3` | `user-000200` … `user-000299` |

Поэтому последовательность `seq` каждого пользователя генерируется только одним продюсером.

## Модель события

```json
{
    "event_id": "ce01394f-a230-4f00-9669-d888471ba7a0",
    "user_id": "user-000042",
    "type": "page_view",
    "seq": 1,
    "produced_at": "2026-12-15T14:00:24.668343+00:00",
    "payload": {
        "poison": false,
        "page": "/page/5"
    }
}
```

## Kafka

Создаются два топика:

| Топик        | Партиции | Replication factor | `min.insync.replicas` |
| ------------ | -------: | -----------------: | --------------------: |
| `events`     |        3 |                  3 |                     2 |
| `events.dlt` |        3 |                  3 |                     1 |

Топики создает одноразовый сервис `kafka-init`. Автосоздание топиков отключено.

Проверка конфигурации топика:

```bash
docker compose exec -T kafka-1 \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-1:9092,kafka-2:9092,kafka-3:9092 \
  --topic events --describe
```

## Запуск

Требуются Docker и Docker Compose.

```bash
docker compose up -d --build
docker compose ps
```

Будут запущены PostgreSQL, три брокера, три продюсера и три консьюмера. Скорость генерации по умолчанию — 10 событий/с на каждого продюсера.

Остановка только продюсеров:

```bash
docker compose stop producer-1 producer-2 producer-3
```

Остановка стенда:

```bash
docker compose down
```

Полная очистка данных стенда:

```bash
docker compose down -v
```

### Переменные окружения

| Переменная            | Значение по умолчанию | Назначение                           |
| --------------------- | --------------------- | ------------------------------------ |
| `KEY_MODE`            | `user_id`             | Ключ сообщения: `user_id` или `none` |
| `PROCESSING_DELAY_MS` | `50`                  | Эмуляция обработки одного события    |

Пример запуска без ключа:

```bash
KEY_MODE=none docker compose up -d --build producer-1 producer-2 producer-3
```

Для сравнения режимов нужны независимые чистые запуски: перезапуск продюсера начинает его внутренние счетчики `seq` заново.

## Проверка `verify`

```bash
./verify
```

Выводятся:

- число пользователей и событий в sink и DLT;
- пропуски в `seq` для каждого пользователя;
- конфликты, когда один `(user_id, seq)` принадлежит разным событиям;
- число отброшенных дублей;
- число нарушений порядка записи.

Событие из DLT считается учтенным и не образует пропуск. Нарушение порядка засчитывается, когда событие с меньшим `seq` имеет больший `write_order`, чем событие с большим `seq` того же пользователя.

## Воспроизведение экспериментов

Для каждого эксперимента используется чистый стенд:

```bash
docker compose down -v

docker compose up -d --build \
  postgres kafka-1 kafka-2 kafka-3 kafka-init \
  consumer-1 consumer-2 consumer-3

sleep 15

docker compose up -d producer-1 producer-2 producer-3
```

Просмотр consumer group:

```bash
docker compose exec -T kafka-1 \
  /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka-1:9092,kafka-2:9092,kafka-3:9092 \
  --group events-processor --describe
```

Просмотр логов:

```bash
docker compose logs -f --tail=50 consumer-1 consumer-2 consumer-3
```

```bash
docker compose logs -f --tail=50 producer-1 producer-2 producer-3
```

## Эксперимент 1. Аварийное завершение консьюмера

### Гипотеза

После `SIGKILL` партиция убитого консьюмера будет назначена другому члену группы. Обработка продолжится с последнего закоммиченного offset. Возможны повторные доставки, которые должны быть отброшены дедупликацией. Пропусков и потерь быть не должно.

### Проведение

1. Зафиксировать назначение партиций, offsets и lag через `kafka-consumer-groups.sh`.
2. Убить консьюмер:

    ```bash
    docker compose kill -s SIGKILL consumer-2
    ```

3. Проверить ребаланс и новые назначения партиций:

    ```bash
    docker compose logs --no-color --since=3m \
      consumer-1 consumer-2 consumer-3
    ```

4. Оставить два консьюмера под нагрузкой на 20–30 секунд.
5. Вернуть консьюмер:

    ```bash
    docker compose up -d consumer-2
    ```

6. Дождаться нулевого lag и выполнить:

    ```bash
    ./verify
    ```

### Фактический результат

До отказа `consumer-2` обрабатывал партицию 1. После `SIGKILL` и обнаружения отказа группой партиция 1 была назначена `consumer-1`.

![sc1](docs/screenshots/Exp2_1.jpg)
![sc2](docs/screenshots/Exp2_2.jpg)

После перезапуска `consumer-2` группа снова состояла из трех членов. Обработка backlog завершилась, и lag всех партиций стал равен нулю.

Все события учтены. Дубликатов не возникло: консьюмер синхронно коммитит offset после каждой записи, и в данном запуске отказ не попал в короткий интервал между записью в sink и commit. Гипотеза о сохранности событий подтвердилась; повторная доставка в этом конкретном запуске не потребовалась.

## Эксперимент 2. Остановка одного, затем второго брокера

### Гипотеза

После остановки первого брокера ISR сократится до двух реплик. Запись продолжится, поскольку `acks=all` и `min.insync.replicas=2` еще могут быть выполнены.

После остановки второго брокера ISR сократится до одной реплики, а часть партиций может остаться без лидера. Подтверждение новых записей станет невозможным. Продюсеры будут повторять отправку и буферизовать сообщения. После восстановления брокеров ISR должен вернуться к трем, обработка продолжится без потери подтвержденных событий.

### Проведение

1. Во время нагрузки остановить первый брокер:

    ```bash
    docker compose stop kafka-1
    ```

2. Через 15–20 секунд проверить лидеров и ISR:

    ```bash
    docker compose exec -T kafka-2 \
      /opt/kafka/bin/kafka-topics.sh \
      --bootstrap-server kafka-2:9092,kafka-3:9092 \
      --topic events --describe
    ```

3. Убедиться, что обработка продолжается, затем остановить второй брокер:

    ```bash
    docker compose stop kafka-2
    ```

4. Через 15–20 секунд проверить состояние через оставшийся брокер:

    ```bash
    docker compose exec -T kafka-3 \
      /opt/kafka/bin/kafka-topics.sh \
      --bootstrap-server kafka-3:9092 \
      --topic events --describe
    ```

5. Зафиксировать поведение продюсеров:

    ```bash
    docker compose logs --no-color --since=3m \
      producer-1 producer-2 producer-3
    ```

6. Вернуть оба брокера:

    ```bash
    docker compose up -d --wait kafka-1 kafka-2
    ```

7. Проверить ISR, дождаться нулевого lag и запустить `./verify`.

### Фактический результат

После остановки `kafka-1` все партиции сохранили лидеров, а ISR сократился до двух реплик:

![Sc3](docs/screenshots/Exp2_3.jpg)

После остановки `kafka-2` лидером всех партиций стал оставшийся брокер 3, ISR каждой партиции содержал только реплику 3. Это ниже `min.insync.replicas=2`, поэтому новые записи с `acks=all` не могли подтвердиться.

![Sc4](docs/screenshots/Exp2_4.jpg)

В логах всех продюсеров зафиксированы disconnect от остановленных брокеров. Окончательных ошибок доставки за время короткого эксперимента не возникло: клиенты продолжали повторные попытки в пределах пятиминутного `message.timeout.ms`.

После запуска `kafka-1` и `kafka-2` ISR всех партиций восстановился до `3,2,1`. Backlog был обработан, lag стал равен нулю.

Все события учтены. Гипотеза подтвердилась: кластер пережил потерю одного брокера без остановки записи, при двух остановленных брокерах запись не могла подтверждаться, а после восстановления обработка завершилась без потерь.

## Эксперимент 3. Изменение ключа сообщений

### Гипотеза

При `KEY_MODE=user_id` все события одного пользователя попадают в одну партицию и обрабатываются последовательно. При `KEY_MODE=none` события пользователя распределяются между партициями, поэтому разные консьюмеры могут записать их в другом порядке.

### Проведение

Запустить стенд с key_mode = none:

```bash
docker compose down -v

docker compose up -d --build \
  postgres kafka-1 kafka-2 kafka-3 kafka-init \
  consumer-1 consumer-2 consumer-3

sleep 15
```

```bash
KEY_MODE=none docker compose up -d \
  producer-1 producer-2 producer-3
```

Посмотреть нарушения порядка в общем виде:

```bash
docker compose exec -T postgres psql -U events -d events -c "
SELECT user_id, COUNT(DISTINCT source_partition) AS partitions
FROM processed_events
GROUP BY user_id
HAVING COUNT(DISTINCT source_partition) > 1
LIMIT 10;
"
```

Для просмотра конкретных нарушений порядка:

```bash
docker compose exec -T postgres psql -U events -d events -c "
SELECT
  lower.user_id,
  lower.seq AS later_seq,
  higher.seq AS earlier_seq,
  lower.source_partition AS later_partition,
  higher.source_partition AS earlier_partition,
  lower.consumer_id AS later_consumer,
  higher.consumer_id AS earlier_consumer
FROM processed_events lower
JOIN processed_events higher
  ON higher.user_id = lower.user_id
 AND higher.seq > lower.seq
 AND higher.write_order < lower.write_order
LIMIT 10;
"
```

### Фактический результат

С `KEY_MODE=none`:

![Sc5](docs/screenshots/Exp2_5.jpg)

Все события учтены, но обнаружено 18 нарушений порядка. Пользователи встречаются в двух или трех партициях.

![Sc6](docs/screenshots/Exp2_6.jpg)

Гипотеза подтвердилась: ключ `user_id` сохраняет порядок внутри одной партиции. Без ключа параллельная обработка разных партиций и разная длительность обработки приводят к инверсиям порядка записи, хотя события не теряются.
