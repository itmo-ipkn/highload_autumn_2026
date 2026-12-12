# HW3: Hadoop + ClickHouse + Redis (локально, Docker Compose)

## Требования и предположения

- Docker Engine 24+, Docker Compose v2 (`docker compose ...`)
- Свободно ~4 ГБ RAM для Hadoop + ~2 ГБ для ClickHouse + ~256 МБ для Redis
- Свободно ~2 ГБ на диске (объёмы HDFS + CSV + данные CH)
- Порты: 9870 (Web UI HDFS), 8123/9000 (ClickHouse), 6379 (Redis)
- Версии: `apache/hadoop:3.3.6`, `clickhouse/clickhouse-server:24.8-lts`, `redis:7.2-alpine`, `python:3.12-slim`
- MapReduce запускается в **local mode**. Streaming требует `python3` в контейнере — он добавлен в `hadoop-base`.

## Запуск

# 1. Включить Rosetta в Docker Desktop (Settings → General) и дождаться перезапуска (на MacOS Apple Silicon)

# 2. Чистый старт: убрать частичные данные неудачного запуска
docker compose down -v
docker compose build
docker compose up -d

# 3. Дождаться init и забрать артефакты
docker compose logs -f hadoop-init    
# ждать "DONE. Artifacts are in ./out"

Первый старт: генерация 250 МБ CSV (~30 с), заливка в HDFS, два MR-запуска (~2–5 мин), налив 10 млн строк в ClickHouse (~1–3 мин), нагрузочный тест Redis (~1–2 мин).

Отчёты и артефакты для скриншотов складываются в `./out`:

| Файл                                                                              | Что это                                       |
|---                                                                                |---                                            |
| `1_fsck_ok.txt`                                                                   | fsck с блоками и локациями реплик (часть 1.2) |
| `2_job_no_combiner.log`, `2_counters_no_combiner.txt`, `2_result_no_combiner.txt` | задача без combiner                           |
| `3_job_combiner.log`, `3_counters_combiner.txt`, `3_result_combiner.txt`          | задача с combiner                             |
| `5_redis_load_report.txt`                                                         | отчёт нагрузочного теста Redis                |

## Часть 1. Hadoop и MapReduce

### Конфигурация
- 1 NameNode + 3 DataNode, `dfs.replication=3`, `dfs.blocksize=32 МБ` → файл 250 МБ разбивается на 8 блоков, каждый блок с 3 репликами на разных DataNode.
- Каталоги HDFS: `/data` (исходник), `/mr` (вывод задач).

### Проверка блоков и реплик (п. 2)
```bash
docker compose exec hadoop-namenode hdfs fsck /data/events.csv -files -blocks -locations
# или посмотреть готовый отчёт
cat out/1_fsck_ok.txt
```
На скриншоте: число блоков (8), для каждого блока — список из 3 DataNode (`DN`/IP). В Web UI `http://localhost:9870` → File Browser → `/data/events.csv` — видно тот же список блоков.

### MR-задача (п. 3)
Hadoop Streaming. Mapper читает CSV, валидирует; битые строки (неверное число полей, нечисловые `user_id`/`amount`, неизвестный тип) пропускаются и попадают в счётчик `hw3.bad_rows` через `reporter:counter`. Reducer выдаёт `type → count, sum_amount`.

### Сравнение с combiner и без (п. 4)
```bash
grep -E "Combine (input|output) records|Reduce input records" out/2_counters_no_combiner.txt out/3_counters_combiner.txt
```

**Объяснение разницы.** Без combiner каждая map-задача отдаёт на reduce по одной паре на каждое событие — `Reduce input records` равен сумме `Map output records` по всем mapper'ам (≈ число валидных строк, миллионы). С combiner mapper'ы агрегируются локально ещё на этапе map: из миллионов пар остаются только строки вида `type → count, sum` — по одной на каждый тип на map-задачу. Поэтому `Combine input records` ≈ числу выходов mapper'ов, `Combine output records` — в тысячи раз меньше, и `Reduce input records` во второй задаче равен именно этому малому числу (каждая map-задача выдаёт по 5 строк — по числу типов). Итоговые суммы в `2_result_*.txt` и `3_result_*.txt` совпадают — combiner меняет только трафик, а не результат. Экономия: передавать по сети миллионы пар против десятков агрегатов.

### Эксперимент: остановка DataNode (п. 5)

**Гипотеза.** При остановке одного из трёх DataNode: (1) fsck покажет все блоки как *under-replicated* (у каждого блока живых реплик останется 2 из 3, но реплики достаточно, чтобы файл оставался читаемым); (2) чтение `/data/events.csv` и запуск Streaming-задачи продолжат работать без ошибок, т.к. фактор репликации 2 ≥ 1; (3) после возврата узла NameNode отправит на него реплики по списку `under-replicated`, и через ~1–3 минуты `fsck` снова покажет 0 under-replicated.

**Шаги проверки.**
```bash
# 1. Фиксируем исходное состояние
docker compose exec hadoop-namenode hdfs fsck /data/events.csv -files -blocks -locations > out/fsck_before.txt

# 2. Останавливаем один DataNode
docker compose stop hadoop-datanode-2

# 3. Через ~1 мин смотрим fsck — все блоки должны стать under-replicated.
docker compose exec hadoop-namenode hdfs fsck /data/events.csv -files -blocks -locations | tee out/fsck_1dn_down.txt

# 4. Проверяем, что чтение работает
docker compose exec hadoop-namenode hdfs dfs -cat /data/events.csv | tail -n 3

# 5. Проверяем, что задача запускается
docker compose run --rm hadoop-init bash -c '
  STREAM_JAR=$(ls /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-*.jar | head -n1)
  hdfs dfs -rm -r -f /mr/out_check
  hadoop jar "$STREAM_JAR" \
    -D mapreduce.job.reduces=1 \
    -files /opt/hw/mr/mapper.py,/opt/hw/mr/reducer.py \
    -mapper "python3 mapper.py" \
    -reducer "python3 reducer.py" \
    -input /data/events.csv \
    -output /mr/out_check'

# 6. Возвращаем узел и ждём ~2-3 мин
docker compose start hadoop-datanode-2

# 7. Убеждаемся, что реплики восстановились
docker compose exec hadoop-namenode hdfs dfsadmin -report
docker compose exec hadoop-namenode hdfs fsck /data/events.csv | tee out/fsck_after_recovery.txt
```

**Ожидаемый результат:** в `fsck_1dn_down.txt` каждый блок помечен `Under-replicated`, у каждого указано 2 локации вместо 3; чтение и задача отрабатывают штатно; после возврата узла `fsck_after_recovery.txt` показывает 0 under-replicated и полные 3 локации. Скриншоты: Web UI NameNode → Datanodes (2/3 live и обратно 3/3), вывод fsck «до», «во время», «после».

## Часть 2. ClickHouse

### Схема
MergeTree, `PARTITION BY toYYYYMM(event_time)` (месячные партиции — типично для потоков событий, легко дропать старые), `ORDER BY (event_type, event_time, user_id)` (ключ сортировки под запросы по типу и времени). `LowCardinality` для `event_type` и `country` — словарное кодирование на 5–6 значениях заметно сжимает данные и ускоряет group by. `amount Decimal(12,2)` — деньги без ошибок округления float.

### Пользователь analyst_ro (п. 3)
Пароль — sha256-хэш строки из `.env` (`ANALYST_PASSWORD="Analyst2026!ro"`). Профиль `readonly=1`, `max_memory_usage=2 GB`, `max_execution_time=30`, квота — 100 запросов в час. Пароль `default` задан через `users.d/default-user.xml` (sha256 от `CLICKHOUSE_PASSWORD`).

### Наполнение (п. 4)
`03_seed.sql`: 10 000 000 строк через `INSERT ... SELECT ... FROM numbers(10000000)`. Время распределено по 3 месяцам, `user_id` — 1..100000, типы — `multiIf(... rand())` с весами 40/30/15/10/5, `amount` — логнормальный шум (экспонента от нормального), для `view`/`click` — 0. Инициируется автоматически при первом старте контейнера (монтируется в `/docker-entrypoint-initdb.d`).

### Запросы (п. 5)

**Гипотеза 5a.** Group by `toStartOfHour(event_time) + event_type` — с 90 днями × 24 ч × 5 типов это 90×24×5 = 10 800 групп, запрос пройдёт за < 1 с, т.к. события уже отсортированы по ключу `(event_type, event_time, ...)`, что даёт локальные group by в пределах гранул без дополнительного перестроения.

**Гипотеза 5b.** Топ-10 по сумме `amount` среди `purchase` — агрегация ~1 млн строк (`purchase` = 10 %), с сортировкой и LIMIT 10: < 1 с на локальной машине.

**Гипотеза 5c.** `quantiles(0.5, 0.9, 0.99)(amount)` по странам — квантили по ~10 млн значений (3 колоночных прохода), < 2 с, значения медианы ≈ exp(ln(μ)) и явно зависят от перекоса стран (американско-европейская разбалка «richer» условно, т.к. amount привязан к стране через тот же `multiIf`).

**Шаги проверки.**
```bash
# от analyst_ro (readonly)
docker compose exec clickhouse clickhouse-client \
  --user analyst_ro --password 'Analyst2026!ro' --multiquery < clickhouse/queries.sql

# либо от default (полный доступ)
docker compose exec clickhouse clickhouse-client \
  --password 'AdminStr0ng#2026' --multiquery < clickhouse/queries.sql
```
Скриншоты: вывод каждого из трёх запросов. Проверка readonly: `INSERT` от analyst_ro должен вернуться с ошибкой.

## Часть 3. Redis

### Конфигурация
- `appendonly yes`, `appendfsync everysec` — теряем не более 1 с записей при падении (компромисс durability/скорость).
- `maxmemory 256mb`, `maxmemory-policy allkeys-lru` — см. объяснение ниже.
- RDB-снапшоты как резерв (`save 900 1`, `save 300 10`, `save 60 10000`).

### Объяснение выбора политики вытеснения
Сценарий — rate limiter: ключи `rl:<user_id>` — счётчики в скользящем окне. Такие ключи естественным образом **устаревают** (TTL = длина окна), у всех равнозначны и нужны только свежие. Политика `allkeys-lru` выкидывает наименее давно использованные ключи по всему пространству — это ровно семантика кэша «живых» счётчиков. Альтернативы: `volatile-lru` — потребовала бы держать TTL на всех ключах и выкидывала бы только их (сложнее в отладке); `noeviction` — при переполнении просто бы ломала запись; `allkeys-lfu` — полезна, если частота использования сильно неравномерна (в rate limiter'е все пользователи равноправны по окну). Для учебного лимитера `allkeys-lru` — самый прямой выбор.

### Сценарий: rate limiter на INCR + EXPIRE

**Алгоритм (fixed window).** Клиент делает `INCR rl:<user_id>`; если результат == 1 — ставит `EXPIRE key WINDOW`; если `INCR` вернул число > `LIMIT` — запрос отклоняется (не нужно ничего удалять, счётчик сам обнулится по TTL в начале следующего окна).

**Гипотеза.**
1. При лимите 5 запросов/10 с на пользователя из 10 000 попыток (20 пользователей × 500 попыток каждый, все внутри одного окна) **допуск ≈ 100**, **отказ ≈ 9 900** (≈ 99 % deny ratio).
2. Redis на локальном контейнере держит **≥ 10 000 ops/s** в этом паттерне (две команды INCR+EXPIRE за операцию, сетевой loopback через docker bridge).
3. Latency **p50 < 0.5 мс**, **p99 < 5 мс**, max < 50 мс.
4. AOF подтверждается через `CONFIG GET appendonly` в отчёте; `evicted_keys` может остаться 0, если суммарный объём ключей < 256 МБ (20 ключей — легко влезают), это ожидаемо: политика настроена, но не срабатывает на объёме.

**Шаги проверки.**
```bash
docker compose up -d redis
docker compose logs -f redis-load   # дождаться завершения
cat out/5_redis_load_report.txt
```

Скриншоты: (1) вывод `out/5_redis_load_report.txt` с Allowed/Denied и latency-перцентиль; (2) вывод `docker compose exec redis redis-cli --scan --pattern 'rl:*' | head` и TTL ключей (`TTL rl:0`) — показывает механику окна; (3) вывод `docker compose exec redis redis-cli INFO stats` с `evicted_keys`, `keyspace_hits`, `total_commands_processed` — подтверждение AOF (`CONFIG GET appendonly`).

## Траблшутинг

- **ClickHouse не пускает** — проверьте, что пароль в `.env` совпадает с sha256 в `users.d/default-user.xml` (см. комментарий выше).
- **Hadoop init падает по datanode** — значит, к моменту запуска ещё не все 3 DataNode поднялись; init ждёт до 10 мин и сам перезапускает счётчик.
- **Порт 9000 занят** — на многих дистрибутивах 9000 занят process supervisor; проброс порта CH native (9000) в compose уже снят с конфликта с Hadoop RPC (Hadoop порт 9000 не публикуется наружу).
- **Проверить состояние Hadoop:** `docker compose exec hadoop-namenode hdfs dfsadmin -report`.
