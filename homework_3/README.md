# HOMEWORK 3.

## Часть 1. Hadoop и MapReduce
### Описание
Вычислительный кластер `MapReduce` на основе `hdfs` и `yarn`, состоящий из подсистемы хранения данных и подсистемы обработки данных.  
Хранение данных реализовано через `hdfs` с одной `namenode` нодой для управления хранением и тремя `datanode` нодами непосредственного хранения данных со следующими настройками:
- `dfs.replication=3`
- `dfs.blocksize=16777216` (16 Megabytes)

Обработка данных реализована через `yarn` с одной `resourcemanager` нодой для координации и тремя `nodemanager` нодами для непосредственной обработки, а так же `historyserver` серивисом для удобного доступа к истории запущенных работ.

### Наблюдения
При добавлении файл разбивается на блоки указанного размера, которые реплицируются между нодами хранения.  
![initial_state](./part_1/screenshots/hdfs_fsck_initial.jpg)  

Остановка двух нод хранения отображается при запросе статуса файла.  
![one_node_down](./part_1/screenshots/hdfs_fsck_only_one_node.jpg)

### Гипотезы и эксперименты
1. MapReduce-задача без `combiner` приводит к передаче по сети всех записей из этапа `map` на вход этапа `reduce`.
На скриншоте видно, что стадия `map` отдает столько же записей, сколько получает.  
![without_combiner](./part_1/screenshots/job_without_combiner.jpg)

2. MapReduce-задача с `combiner` редуцирует записи на этапе `map`, что приводит к передаче по сети значительно меньшего количества данных из этапа `map` на вход этапа `reduce`.
На скриншоте видно, что стадия `map` отдает меньшее, по сравнению с получаемым, количество записей.
Это поведение обусловлено свойством коммутативности - частичная агрегация может быть проведена любое количество раз в любом месте.
![with_combiner](./part_1/screenshots/job_with_combiner.jpg)  
Можно сделать вывод, что `combiner` дает выигрыш в меньшем количестве передаваемых по сети данных между этапами обработки данных.

3. Влияние остановки одной `datanode` ноды на чтение файла и запуск задачи.  
**Гипотеза:** чтение файла и запуск задачи должны проходить штатно.  
**Эксперимент:** гипотеза подтверждена, файл доступен к чтению, задача запускается и завершается успешно.Скриншоты не приложены в силу отсутствия какой-либо новой информации на них по сравнению с уже приведенными. При восстановлении ноды репликация тоже восстанавливается.

### Запуск
- Копируем переменные окружения
```sh
make cp_env
```
- Собираем образ генератора
```sh
make build
```
- Запускаем все сервисы
```sh
docker compose up -d
```
- Проверяем загрузку файла
```sh
make check_file
```
- Запускаем `map-reduce` задачу (без `combiner`)
```sh
make run_mapred
```
- Просмотр результатов задачи (без `combiner`)
```sh
make cat_results
```
- Запускаем `map-reduce` задачу вместе с `combiner`'ом
```sh
make run_mapred_combiner
```
- Просмотр результатов задачи с `combiner`'ом
```sh
make cat_results_with_combiner
```
- Удаляем при необходимости результаты предыдущего запуска задач
```sh
make rm_outdated_results
```
- Останавливаем все сервисы
```sh
docker compose down
```

## Часть 2. Clickhouse
### Описание
Сервис аналитики на основе `Clickhouse`. База данных инициализируется при первом запуске на основе представленных скриптов.

1. `01_schema.sql` - создание таблицы `events`.
```sql
CREATE TABLE IF NOT EXISTS events
(
    event_time DateTime,
    event_type LowCardinality(String),
    user_id UInt64,
    country LowCardinality(String),
    amount Decimal(12, 2)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(event_time)
ORDER BY event_time;
```
2. `02_users.sql` - создание пользователя `analyst_ro` (с предустановленным паролем `my_password`).
```sql
CREATE SETTINGS PROFILE IF NOT EXISTS analyst_profile
SETTINGS
    readonly = 1,
    max_memory_usage = 2147483648,
    max_execution_time = 30;

CREATE USER IF NOT EXISTS analyst_ro IDENTIFIED WITH sha256_hash BY '0C268556C1680BEF0640AAC1E7187566704208398DA31F03D18C74F5C5BE5053' SALT '4FB16307F5E10048196966DD7E6876AE53DE6A1D1F625488482C75F14A5097C7' PROFILE 'analyst_profile';

CREATE QUOTA IF NOT EXISTS analyst_quota FOR INTERVAL 1 hour MAX queries = 100 TO analyst_ro;
```
Пароль пользователя `default` задается при инициации БД значением из переменных окружения.

3. `03_seed.sql` - наполнение таблицы events 10_000_000 записей.

### Аналитические запросы и результат их выполнения
1. Число событий по `event_type` и `toStartOfHour(event_time)`.
```sql
SELECT
    toStartOfHour(event_time),
    event_type,
    count(event_type)
FROM events
GROUP BY
    toStartOfHour(event_time),
    event_type
ORDER BY toStartOfHour(event_time) ASC
FORMAT PrettyCompact
SETTINGS output_format_pretty_max_rows = 50;
```
![first_query](./part_2/screenshots/first_query.jpg)

2. Топ-10 пользователей по сумме `amount` среди `purchase`.
```sql
SELECT
    user_id,
    SUM(amount) AS total
FROM events
WHERE
    event_type='purchase'
GROUP BY user_id
ORDER BY total DESC
LIMIT 10;
```
![second_query](./part_2/screenshots/second_query.jpg)

3. quantiles(0.5, 0.9, 0.99)(amount) по странам.
```sql
SELECT
    country,
    event_type,
    quantiles(0.5, 0.9, 0.99)(amount)
FROM events
GROUP BY
    country,
    event_type
ORDER BY
    country ASC,
    event_type ASC;
```
![third_query](./part_2/screenshots/third_query.jpg)

### Запуск
- Копируем переменные окружения:
```sh
make cp_env
```
- Запускаем сервис
```sh
docker compose up -d
```
- Останавливаем сервис
```sh
docker compose down
```

## Часть 3. Redis
### Описание
Leader board service на основе `sorted set`.

Настройки Redis:
- `appendonly yes` (AOF)
- `maxmemory`: 1073741824 (1 GB)
- `maxmemory-policy`: `noeviction`

Выбор политики вытеснения данных обусловлен недопустимостью потери данных данных для таблицы очков участников. В этом режиме при достижении лимита памяти сервис отвечает ошибкой на попытку записи, но продолжает обслуживать запросы на чтение.

### Запуск
- Копируем переменные окружения:
```sh
make cp_env
```
- Копируем файл с аутентификационными данными пользователей Redis:
```sh
make cp_creds
```
- Запускаем сервис
```sh
docker compose up -d
```
- Останавливаем сервис
```sh
docker compose down
```

### Endpoints
- `GET /api/v1/leader_board` - текущие топ-10 участников
- `POST /api/v1/leader_board` - добавление записи

Пример полезной нагрузки POST-запроса на добавление данных:
```json
{
    "username": "leo",
    "value": 10
}
```

Адрес сервиса `http://127.0.0.1:8000/`

![leader_board](./part_3/screenshots/leader_board.jpg)
