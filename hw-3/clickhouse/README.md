# ClickHouse: что можно узнать из 10 млн событий

Здесь один стенд и три аналитических вопроса: как меняется число событий по часам, кто потратил больше всех и как распределены суммы по странам. Данные генерируются при первом запуске, а запросы лежат в `queries/`, чтобы любой результат можно было повторить.

Для запуска нужен Docker Compose. После перехода в каталог `hw-3/clickhouse/` все команды ниже выполняются из него.

## Подготовка стенда

Из корня репозитория:

```sh
cd hw-3/clickhouse
docker compose up -d
docker compose exec clickhouse clickhouse-client --password lab-default-2026 --query "SELECT count() FROM default.events"
```

При первом старте ClickHouse последовательно выполняет `init/01_schema.sql`, `init/02_users.sql` и `init/03_seed.sql`: создаёт таблицу, пользователя только для чтения и загружает 10 млн строк. Это может занять несколько минут. Когда последняя команда выводит `10000000`, можно запускать опыты. Если загрузка ещё идёт, посмотрите `docker compose logs -f clickhouse` и повторите проверку.

События относятся к сентябрю–ноябрю 2026 года. Генератор выбирает типы с разной частотой: примерно 55% `view`, 25% `click`, 10% `add_to_cart`, 8% `purchase` и 2% `refund`. Для `view` и `click` сумма равна нулю; для остальных она строится по `10000 × U⁴`, поэтому небольшие суммы встречаются чаще крупных. `user_id` лежит в диапазоне от 1 до 100000, страна выбирается из `RU`, `US`, `DE`, `IN` и `BR`. После повторной генерации точные числа изменятся.

Таблица `default.events` использует `MergeTree`, партиции по месяцу и сортировку по `(event_type, event_time, user_id)`. Тип и время стоят в начале ключа, так как два из трёх запросов работают с типом события, а первый ещё и группирует данные по времени. `event_type` и `country` хранятся как `LowCardinality(String)`, `amount` – как `Decimal(12, 2)`.

Если нужно проверить схему и состав данных перед опытами:

```sh
docker compose exec clickhouse clickhouse-client --password lab-default-2026 --query "SHOW CREATE TABLE default.events"
docker compose exec clickhouse clickhouse-client --password lab-default-2026 --query "SELECT toYYYYMM(event_time) AS month, count() FROM default.events GROUP BY month ORDER BY month"
docker compose exec clickhouse clickhouse-client --password lab-default-2026 --query "SELECT min(user_id), max(user_id), count() FROM default.events"
docker compose exec clickhouse clickhouse-client --password lab-default-2026 --query "SELECT event_type, count(), min(amount), max(amount) FROM default.events GROUP BY event_type ORDER BY count() DESC"
```

## Опыт 1. Сколько событий происходит за час

**Вопрос.** Можно ли одним запросом увидеть число событий каждого типа по часам?

```sh
docker compose exec -T clickhouse clickhouse-client --password lab-default-2026 < queries/01_events_by_hour.sql
```

Запрос группирует строки по `event_type` и началу часа. В показанном прогоне за первый час 1 сентября получилось 2 594 `view`, 1 136 `click` и 357 `purchase`. В SQL стоит `LIMIT 20`: он сокращает вывод для скриншота, а не число событий, участвующих в подсчёте.

![Количество событий по типу и часу](results/01_events_by_hour.png)

## Опыт 2. Кто потратил больше всех

**Вопрос.** Какие десять пользователей набрали наибольшую сумму покупок?

```sh
docker compose exec -T clickhouse clickhouse-client --password lab-default-2026 < queries/02_top_purchase_users.sql
```

Здесь важно сначала оставить только `purchase`, а затем сложить `amount` по `user_id`. В показанном прогоне первым стал пользователь `17972` с суммой `71744.01`. Это результат конкретной генерации данных: при новом заполнении лидер может измениться.

![Топ-10 пользователей по сумме покупок](results/02_top_purchase_users.png)

## Опыт 3. Почему медиана суммы равна нулю

**Вопрос.** Как выглядят медиана и верхние квантили суммы для каждой страны, если учитывать все события?

```sh
docker compose exec -T clickhouse clickhouse-client --password lab-default-2026 < queries/03_country_quantiles.sql
```

Запрос считает квантили 0.5, 0.9 и 0.99 по `amount`. На скриншоте медиана во всех странах равна нулю, а верхние квантили положительные. Причина в данных: около 80% строк – это `view` и `click` с нулевой суммой. Значит, нулевая медиана отвечает именно на вопрос о **всех событиях**. Если интересуют только ненулевые операции, запросу нужен отдельный фильтр; здесь он намеренно не применяется.

![Квантили суммы по странам](results/03_country_quantiles.png)

## Проверка доступа аналитика

Пользователь `analyst_ro` может читать `default.events`, но не менять данные. Профиль ограничивает память запроса 2 000 000 000 байтами и время 30 секундами, квота разрешает до 100 запросов за час. Учебные пароли этого стенда: `default` – `lab-default-2026`, `analyst_ro` – `lab-analyst-2026`.

```sh
docker compose exec clickhouse clickhouse-client --user analyst_ro --password lab-analyst-2026 --query "SELECT count() FROM default.events"
docker compose exec clickhouse clickhouse-client --user analyst_ro --password lab-analyst-2026 --query "INSERT INTO default.events VALUES (now(), 'view', 1, 'RU', 0)"
```

Первый запрос возвращает число строк, второй ожидаемо завершается `ACCESS_DENIED`: права на запись пользователю не выданы. Именно эта ошибка видна над успешным почасовым запросом на первом скриншоте. Вход под `default` без пароля тоже должен завершиться ошибкой.

При необходимости настройки можно посмотреть командами `SHOW CREATE USER analyst_ro`, `SHOW CREATE SETTINGS PROFILE analyst_profile` и `SHOW CREATE QUOTA analyst_quota` через `clickhouse-client` с паролем `default`.

## Остановка и повторение

`docker compose down` останавливает стенд, сохраняя таблицу в именованном томе `clickhouse_data`. Повторный `docker compose up -d` не генерирует данные заново. Для нового опыта с пустым томом выполните `docker compose down -v`, затем `docker compose up -d`: это удалит данные данного Compose-проекта и снова запустит init-скрипты. HTTP доступен на `localhost:8123`, нативный протокол – на `localhost:9000`.
