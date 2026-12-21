# HW2/3 — очередь Kafka

Учебная система генерации и обработки событий на Kafka: кластер из трёх
брокеров в режиме KRaft, три продюсера, три консьюмера consumer group
`events-processor`, общий sink в PostgreSQL, dead letter topic и CLI-проверка
корректности. Эксперименты с отказами воспроизводятся одним скриптом.

## Архитектура

```text
                        +-----------------------------+
                        |  3 x KRaft controller       |
                        |  kafka-controller-1..3      |
                        +--------------+--------------+
                                       |
             +-------------------------+-------------------------+
             |                         |                         |
      +------+------+           +------+------+           +------+------+
      |   kafka-1   |           |   kafka-2   |           |   kafka-3   |
      |  broker     |           |  broker     |           |  broker     |
      +------+------+           +------+------+           +------+------+
             |                         |                         |
             +------ topics: events (3p, RF3, minISR2) ----------+
             |                events.dlt (3p, RF3, minISR2)      |
             |                                                   |
   +---------+---------+                              +----------+---------+
   | producer-1..3     |                              | consumer-1..3      |
   | key=user_id       |  --- events --->             | group events-     |
   | acks=all,         |                              | processor         |
   | idempotence=true  |                              | manual commits    |
   +-------------------+                              +----------+--------+
                                                                 |
                                                     +-----------+-----------+
                                                     | PostgreSQL sink       |
                                                     | sink_events + dedup   |
                                                     +-----------------------+
```

Контроллеры вынесены в отдельные процессы: в эксперименте 4.2 мы останавливаем
два **брокера**, и кворум контроллеров при этом должен остаться живым, иначе
кластер не сможет выбрать новых лидеров партиций.

## Модель события

Продюсер пишет в `events` JSON:

```json
{
  "event_id": "b5c6c0b2-5f1c-4f0e-9d84-6f7c3a0f9a11",
  "user_id": "user-0042",
  "type": "purchase",
  "seq": 17,
  "produced_at": "2026-11-28T19:40:12.123456+00:00",
  "payload": {"path": "/purchase", "price": 199.9}
}
```

* `event_id` — UUID события;
* `user_id` — владелец события; каждый `user_id` закреплён ровно за одним
  подом-продюсером (`index % 3 == producer_id - 1`), поэтому `seq` ведётся
  одним процессом;
* `type` — `page_view`, `add_to_cart` или `purchase`;
* `seq` — порядковый номер события пользователя, начиная с 1, без пропусков;
* `produced_at` — время генерации;
* `payload` — произвольный JSON. Примерно у 2% событий стоит
  `"poison": true`: обработчик на таком событии всегда падает.

## Запуск

Нужен Docker с Compose. Из каталога `hw-2/lab`:

```bash
docker compose up -d --build          # кластер, топики, sink, 3+3 подов
docker compose run --rm verify        # проверка sink + events.dlt
docker compose down -v                # остановить и очистить состояние
```

Первая строка `verify` — GitHub-логин и текущее время (UTC); логин задаётся
переменной `GITHUB_LOGIN` (по умолчанию `cry1s`).

Полезные команды:

```bash
# наблюдать обработку и ребалансы
docker compose logs -f consumer-1 consumer-2 consumer-3

# проверить, что группа догнала хвост топика (лаг = 0)
docker compose run --rm --no-deps -T verify python lag.py --timeout 120

# посмотреть топики и партиции с хоста (внешние listener'ы 19094..19096)
docker exec highload-lab2-kafka-1-1 \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic events
```

Параметры нагрузки — в `.env.example` (можно скопировать в `.env`):
`EVENTS_PER_SEC` на продюсера, `USERS`, `POISON_RATIO`,
`PROCESSING_DELAY_MS`, `COMMIT_BATCH_SIZE`, `KEY_MODE`.

## Как устроены гарантии

**Продюсеры.** Ключ сообщения — `user_id` (в эксперименте 4.4 можно выключить
через `KEY_MODE=none`), `acks=all`, `enable.idempotence=true`. Ошибки доставки
не глотаются: delivery report пишет `delivery failed ...` в лог, а раз в 5
секунд печатается `status sent=... queued=...`, по которому видно накопление
очереди при недоступности брокеров. По SIGTERM продюсер перестаёт генерировать
события и делает `flush(30)`, поэтому буферизованные сообщения досылаются.

**Консьюмеры.** `enable.auto.commit=false`. Оффсет попадает в коммит только
после успешной записи в sink. Коммиты батчируются по
`COMMIT_BATCH_SIZE` (по умолчанию 10), а при простое (`poll` вернул `None`)
неполный батч коммитится сразу — так лаг группы доходит до нуля, но
необработанные сообщения всё равно не коммитятся. При ребалансе в `on_revoke`
коммитятся все уже обработанные оффсеты, которые ещё не были закоммичены.
`auto.offset.reset=earliest` выбран осознанно: если у группы ещё нет
сохранённых оффсетов (первый запуск, истёк retention `__consumer_offsets`),
лучше перечитать топик с начала и подавить дубли идемпотентной записью, чем
молча потерять события, произведённые, пока группа была недоступна
(`latest`).

**Sink.** Таблица `sink_events` с `event_id uuid PRIMARY KEY`; запись —
`INSERT ... ON CONFLICT (event_id) DO NOTHING`. Если строка уже есть, это
повторная доставка: в той же транзакции увеличивается счётчик
`dedup_stats.duplicates`. Для каждого события сохраняются `user_id`, `seq`,
`event_id`, `consumer_id`, топик, партиция, оффсет. `insert_order bigserial`
фиксирует порядок фактических вставок — по нему `verify` ищет нарушения
порядка.

**Ядовитые события.** Консьюмер делает 3 попытки обработки (каждая с
`PROCESSING_DELAY_MS`), после чего отправляет исходное сообщение в `events.dlt`
с заголовками `error_reason`, `original_topic`, `original_partition`,
`original_offset`, `original_event_id`, `consumer_id`, дожидается доставки
(`flush`) и только затем коммитит оффсет. Партиция не блокируется.

**verify.** Читает `events.dlt` с начала (без вступления в рабочую группу),
читает `sink_events` и `dedup_stats`, затем для каждого `user_id`:

* проверяет, что `seq` идут от 1 без пропусков по объединению sink и DLT;
* печатает число отброшенных дублей;
* считает нарушения порядка: событие с меньшим `seq`, вставленное в sink
  позже события с большим `seq`;
* печатает `PASS`/`FAIL` и завершается с ненулевым кодом при пропусках.

## Эксперименты

Все эксперименты запускаются из `hw-2/lab`:

```bash
python scripts/experiments.py 1      # kill -9 консьюмера
python scripts/experiments.py 2      # остановка двух брокеров
python scripts/experiments.py 3      # KEY_MODE=user_id vs none
python scripts/experiments.py all    # все три подряд
```

Каждый прогон начинается с чистого состояния (`docker compose down -v`),
ждёт готовности стека, останавливает продюсеров по SIGTERM, ждёт лаг 0,
запускает `verify` и складывает сырые выводы в `docs/experiments/`.

### 4.1. `kill -9` одного консьюмера

**Гипотеза.** Убитый под не успевает закоммитить последний неполный батч
(до `COMMIT_BATCH_SIZE` сообщений на партицию). Через `session.timeout.ms`
(10 с) группа ребалансируется, партиции убитого пода достаются двум живым.
Обработка продолжится с последнего закоммиченного оффсета, поэтому часть
событий будет доставлена повторно — их отбросит идемпотентная запись, и
появится ненулевой счётчик дублей. Потерь быть не должно; порядок внутри
пользователя сохраняется, потому что ключ — `user_id` и все его события
лежат в одной партиции.

**Что сделано.** Стек отработал 20 секунд под нагрузкой, затем:

```bash
docker compose kill --signal SIGKILL consumer-1
```

**Результат.**

```text
sink events       : 1468
dlt events        : 28
users             : 100
duplicates dropped: 2
order violations  : 0
seq gaps          : 0
RESULT: PASS
```

В логах видно, что `consumer-1` завершился с кодом 137, оставшиеся поды
зафиксировали обработанные оффсеты перед отдачей партиций и подхватили их:

```text
consumer-3  rebalance: revoking ['events[2]']
consumer-3  committed 1 processed offset(s) during rebalance: 2@395
consumer-3  rebalance: assigned ['events[2]@-1001']
consumer-2  rebalance: revoking ['events[1]']
consumer-2  committed 1 processed offset(s) during rebalance: 1@353
consumer-2  rebalance: assigned ['events[0]@-1001', 'events[1]@-1001']
consumer-2  duplicate delivery discarded ... user-0090 seq=3
consumer-2  duplicate delivery discarded ... user-0038 seq=15
```

**Объяснение.** Дубли (2) — это ровно те сообщения, которые были записаны в
sink, но не попали в закоммиченный батч до `SIGKILL`. Sink отбросил их по
`event_id`, пропусков нет. Нарушений порядка нет: ключ `user_id` удерживает
события пользователя в одной партиции, а партиция обрабатывается одним
консьюмером последовательно.

**Скриншоты.**

![Ребаланс после kill -9](docs/screenshots/exp1-rebalance.png)

![verify после kill -9](docs/screenshots/exp1-verify.png)

### 4.2. Остановка одного брокера, затем второго

**Гипотеза.** После остановки `kafka-3` контроллеры выберут новых лидеров для
партиций, которые вели себя на нём; `acks=all` продолжит работать, потому что
в ISR остаются два брокера, а `min.insync.replicas=2` ещё выполняется.
После остановки `kafka-2` останется один брокер: ISR станет равен 1, и
продюсеры начнут получать `NotEnoughReplicasException`, складывая сообщения в
локальную очередь и повторяя отправку. Консьюмеры смогут читать с оставшегося
лидера, но коммиты в `__consumer_offsets` тоже упрутся в `min.insync.replicas`
и будут повторяться. Данные не потеряются: после возврата брокеров очередь
продюсеров сольётся, консьюмеры догонят хвост, а идемпотентная запись
погасит возможные дубли.

**Что сделано.** Стек отработал 20 секунд, затем:

```bash
docker compose stop kafka-3      # ждём 10 с, смотрим выбор лидера
docker compose stop kafka-2      # ждём 25 с, смотрим поведение продюсеров
docker compose start kafka-2 kafka-3
```

**Результат.**

```text
sink events       : 2851
dlt events        : 63
users             : 100
duplicates dropped: 0
order violations  : 0
seq gaps          : 0
RESULT: PASS
```

Во время отказа очередь продюсеров росла, а брокер фиксировал нехватку ISR:

```text
producer-2  status sent=401 failed=0 queued=28
producer-2  status sent=551 failed=0 queued=178
producer-2  status sent=701 failed=0 queued=328
kafka-1     NotEnoughReplicasException: The size of the current ISR Set(1)
            is insufficient to satisfy the min.isr requirement of 2
            for partition events-0
producer-2  status sent=751 failed=0 queued=0      # после возврата брокеров
```

**Объяснение.** Пока живы два брокера, кластер продолжает принимать записи:
ISR = 2 удовлетворяет `min.insync.replicas=2`. С одним брокером запись
невозможна, поэтому продюсеры не теряют сообщения, а буферизуют их
(`queued` рос примерно до 330 на под) и повторяют; после восстановления
очередь ушла в ноль. Консьюмеры в это время получали
`COORDINATOR_NOT_AVAILABLE` на коммитах, но продолжали читать и писать в sink,
а коммиты повторяли. `verify` не нашёл ни пропусков, ни нарушений порядка.
Отдельный кворум контроллеров позволил выбирать лидеров, пока брокеры падали.

**Скриншоты.**

![Рост очереди и NotEnoughReplicas](docs/screenshots/exp2-producer-backlog.png)

![verify после возврата брокеров](docs/screenshots/exp2-verify.png)

### 4.4. `KEY_MODE=none` против ключа `user_id`

**Гипотеза.** При ключе `user_id` все события пользователя попадают в одну
партицию и обрабатываются одним консьюмером последовательно — нарушений
порядка быть не должно. Без ключа партиционер раскладывает события одного
пользователя по разным партициям, а их обрабатывают разные консьюмеры
параллельно, поэтому меньший `seq` может оказаться в sink позже большего.
Пропусков и потерь быть не должно в обоих режимах.

**Что сделано.** Два независимых прогона с чистым состоянием:

```bash
KEY_MODE=user_id python scripts/experiments.py 3
# внутри: прогон A с user_id, reset, прогон B с KEY_MODE=none
```

**Результат.**

| режим | sink | dlt | дубли | нарушения порядка | пропуски |
|---|---:|---:|---:|---:|---:|
| `KEY_MODE=user_id` | 873 | 18 | 0 | **0** | 0 |
| `KEY_MODE=none` | 858 | 10 | 0 | **14** | 0 |

Нарушения в режиме без ключа видны и по пользователям:

```text
user-0087: seq 1..10 OK (sink=10, dlt=0, order_violations=3)
user-0091: seq 1..6  OK (sink=6,  dlt=0, order_violations=1)
user-0093: seq 1..6  OK (sink=6,  dlt=0, order_violations=1)
```

**Объяснение.** Kafka гарантирует порядок только внутри партиции. Ключ
`user_id` — это и есть способ удержать все события пользователя в одной
партиции. Без ключа события пользователя распределяются между тремя
партициями и тремя консьюмерами; каждый консьюмер обрабатывает свою партицию
последовательно, но между партициями порядок не синхронизирован, поэтому
`insert_order` в sink расходится с `seq`. Потерь нет: `verify` видит все
`seq` в объединении sink и DLT.

**Скриншоты.**

![Сравнение режимов ключа](docs/screenshots/exp3-comparison.png)

![Нарушения порядка по пользователям](docs/screenshots/exp3-order-violations.png)

## Структура каталога

```text
hw-2/lab/
  compose.yaml                  кластер, топики, sink, поды, verify
  .env.example                  параметры нагрузки
  app/
    common.py                   конфиг, событие, graceful shutdown
    producer.py                 генерация событий и flush по SIGTERM
    consumer.py                 обработка, DLT, ручные коммиты, ребаланс
    verify.py                   CLI-проверка sink + events.dlt
    lag.py                      ожидание нулевого лага группы
    Dockerfile, requirements.txt
  kafka/create-topics.sh        одноразовое создание топиков
  postgres/init.sql             схема sink и счётчик дублей
  scripts/experiments.py        воспроизводимые эксперименты 4.1/4.2/4.4
  docs/experiments/             сырые выводы verify по каждому прогону
  docs/screenshots/             скриншоты для README
```

## Примечания

* Автосоздание топиков выключено (`KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`);
  `events` и `events.dlt` создаёт сервис `kafka-init`.
* Внешние listener'ы брокеров — `localhost:19094`, `localhost:19095`,
  `localhost:19096`; внутри compose используется `kafka-N:9092`.
* JVM heap ограничен: 256 МБ на брокер и 128 МБ на контроллер.
* Для чистого старта используйте `docker compose down -v`: sink, offsets и
  данные Kafka хранятся в именованных volume'ах.
* Скриншоты в README — это отрендеренные фрагменты реальных выводов из
  `docs/experiments/`; при необходимости их можно заменить на живые снимки
  экрана, не меняя текст эксперимента.
