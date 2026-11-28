# HW2. Очередь Kafka

## Запуск

Запустить можно из каталога `hw2` следующими командами:

```sh
export GITHUB_LOGIN=pavliks
docker compose -p hw2 up -d --build
docker compose -p hw2 wait producer-1 producer-2 producer-3
docker compose -p hw2 run --build --rm --no-deps verify
docker compose -p hw2 down
```

Через docker compose запускаются по три контейнера: три брокера KRaft, три продюсера и три консьюмера. Одноразовый сервис `topics` создаёт `events` и `events.dlt` с тремя партициями и RF=3. Для `events` задана настройка `min.insync.replicas=2`. Автосоздание топиков отключили. Клиенты на хосте могут подключаться через url `localhost:19092,localhost:19093,localhost:19094`.

Продюсер формирует событие с UUID `event_id`, `user_id`, типом `page_view`, `add_to_cart` или `purchase`, номером `seq` от 1, временем `produced_at` и JSON-объектом `payload`. Каждый продюсер генерирует события для своего набора пользователей. Около 2% событий получают `payload.poison=true`. Ключ по умолчанию равен `user_id`. В режиме `KEY_MODE=none` ключ отсутствует. Продюсер использует `acks=all` и идемпотентную отправку, логирует ошибки и ждёт подтверждения буфера при SIGTERM.

Группа `events-processor` имитирует обработку с задержкой `PROCESSING_DELAY_MS` (по умолчанию 30 мс). В базе SQLite сохраняем пользователя, номер события, UUID, номер консьюмера и исходную позицию в Kafka. Повторный UUID увеличивает отдельный счётчик. Консьюмер коммитит только обработанные оффсеты, в том числе при отзыве партиции. `earliest` позволяет новой группе прочитать уже опубликованные события. После третьей ошибки poison уходит в DLT с причиной и исходными топиком, партицией и оффсетом. Оффсет такого события можно коммитить после подтверждения Kafka.

`verify` печатает GitHub-логин и время, ждёт завершения обработки и сверяет диапазоны `seq` по базе SQLite и DLT топик. Запись считается нарушением порядка, если у того же пользователя раньше записан больший `seq`. Каждая такая запись считается один раз. Для чистого повторного запуска используйте новый проект docker compose. При повторном запуске продюсера на старых данных `seq` начнутся заново.

## Эксперименты

Для каждого опыта нужен новый проект docker compose со свежими томами. Перед следующим прогоном остановите предыдущий проект, чтобы освободить порты. `docker compose -p ИМЯ down -v` удалит данные только выбранного проекта.

### SIGKILL консьюмера

Моя гипотеза. После ребаланса новый владелец начнёт с закоммиченного оффсета. Записанное в базе SQLite между коммитом и сигналом SIGKILL придёт повторно. База SQLite отбросит дубли.

```sh
COMMIT_INTERVAL=4 docker compose -p hw2-kill up -d --build
docker compose -p hw2-kill logs consumer-1
docker compose -p hw2-kill kill -s SIGKILL consumer-1
docker compose -p hw2-kill wait producer-1 producer-2 producer-3
docker compose -p hw2-kill logs consumer-2 consumer-3
docker compose -p hw2-kill run --build --rm --no-deps verify
```

Сигнал SIGKILL выполняется под нагрузкой. Сопоставить `committed ... next_offset` старого владельца и `first read` нового для той же партиции.

### Остановка двух брокеров

Моя гипотеза. После потери одного брокера лидеры сменятся, при двух репликах в ISR подтверждения продолжатся. После второй остановки останется один брокер и запись в `events` приостановится. Консьюмеры ещё могут обработать доступные записи. После восстановления Kafka подтвердит отложенные отправки, если таймаут доставки для них ещё не истёк.

```sh
docker compose -p hw2-brokers up -d --build
docker compose -p hw2-brokers exec broker-3 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server broker-3:29092 --describe --topic events
```

Остановить лидера партиции 0 командой `docker compose -p hw2-brokers stop broker-N`. Повторить `--describe` через живой брокер и остановить нового лидера. Сравнить `sent` и `confirmed` в логах продюсера и прогресс консьюмеров. Вернуть оба брокера командой `docker compose -p hw2-brokers start broker-N broker-M`, дождаться окончания генерации и выполнить `docker compose -p hw2-brokers run --build --rm --no-deps verify`.

### Ключ и порядок

Моя гипотеза. С ключом все сообщения пользователя попадут в одну партицию. Без ключа их смогут обрабатывать параллельно, и часть событий с меньшим `seq` попадёт в базу SQLite позже большего.

```sh
KEY_MODE=none docker compose -p hw2-none up -d --build
docker compose -p hw2-none wait producer-1 producer-2 producer-3
docker compose -p hw2-none run --build --rm --no-deps verify
```

Сравнить с обычным запуском при тех же параметрах нагрузки.

## Результаты

Выполнены прогоны с COMMIT_INTERVAL=4 и после первого коммита остановил consumer-1 через SIGKILL. Последний коммит для партиции 0 указал следующий оффсет 93. После ребаланса consumer-2 получил партиции [0, 1] и начал читать партицию 0 с оффсета 93.
verify учёл все 3600 событий: 3523 уникальные записи в SQLite и 77 уникальных событий в DLT. SQLite отбросил 40 повторных доставок, в DLT обнаружен один повтор. Итоговый lag равен нулю, пропусков и нарушений порядка нет. Гипотеза подтвердилась: записи, успевшие попасть в SQLite или DLT до коммита исходного оффсета, были доставлены повторно.

![SIGKILL и вывод verify](evidence/sigkill.png)
