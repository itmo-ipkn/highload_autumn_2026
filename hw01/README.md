# ДЗ 1 · Автоматизация Grafana

[Скринкаст работы под нагрузкой](https://drive.google.com/file/d/157cQZ7IB3SthoI8cEasorqJQQDo0xmQT/view?usp=sharing)

[Условие](https://docs.google.com/document/d/1ruWDWTjRi0PeN3KMtH7e9taFKIIyBZn9o4rnWfF6B3U/edit) · ФиБ / fullstack · Java 21, Spring Boot 3.5.7, Prometheus 3.5.0, Grafana 12.1.1.

## Быстрый запуск

Из каталога `hw01` на машине с Docker Compose v2

```sh
cp .env.example .env
docker compose up
```

Для фонового запуска используй `docker compose up -d --build`. Команда собирает приложение и оба инструмента в один образ. После готовности приложений и Grafana сервис `dashboard` читает маршруты и создаёт дашборд. Затем стартует `load`. Успешное завершение `credentials` и `dashboard` с кодом 0 штатно. Подожди 2–3 минуты, пока накопятся данные и завершится разгон.

Открой [Items · HTTP](http://127.0.0.1:3000/d/items-http/items-c2b7-http). Пользователь по умолчанию — `admin`. Пароль создаётся при первом запуске и хранится в отдельном Docker-томе. На macOS его можно скопировать в буфер обмена без вывода в терминал. Введи пароль до записи экрана.

```sh
docker compose exec -T grafana cat /run/local/password | pbcopy
```

| Адрес | Назначение |
|---|---|
| [8081](http://127.0.0.1:8081/health), [8082](http://127.0.0.1:8082/health) | Два экземпляра с раздельной памятью, `1 / msk` и `2 / spb` |
| [Список ручек](http://127.0.0.1:8081/handlers) · [метрики](http://127.0.0.1:8081/metrics) | Одинаковые служебные пути на обоих портах |
| [Prometheus](http://127.0.0.1:9090/targets) | Две цели с опросом раз в 5 секунд |
| [Grafana](http://127.0.0.1:3000) | Источник данных `items-prom` создаётся через provisioning |

В другом терминале из того же каталога

```sh
docker compose ps -a
curl -fsS localhost:8081/handlers
docker compose logs --tail=3 load
python3 scripts/check.py --metrics --dashboard
```

Проверка требует Python 3 со стандартной библиотекой. Она вызывает все три метода, проверяет 400/404, гистограммы и метки, обе цели Prometheus, источник Grafana и структуру дашборда. Для повторной генерации выполни `docker compose run --rm --no-deps dashboard`. Для остановки — `docker compose stop`.

## Что измеряется

[ItemController](src/main/java/itmo/highload/items/ItemController.java) хранит записи в памяти процесса. `POST /items` принимает `{"name":"book"}` и возвращает 201 с созданным ID. `GET /items/{id}` и `PUT /items/{id}` работают с этим ID на том же поде. Пустое имя даёт 400, неизвестный ID — 404. При перезапуске записи теряются.

Spring MVC и Micrometer измеряют каждый запрос один раз. [Фильтр](src/main/java/itmo/highload/items/HttpRequestObservationPredicate.java) исключает `/health`, его вложенные пути, `/metrics` и `/handlers`. Очередной опрос мониторинга не увеличивает RPS сервиса. В [настройках](src/main/resources/application.properties) `pod_id` и `datacenter` берутся из `POD_ID` и `DATACENTER`. Метки `method` и `uri` отличают GET от PUT, но объединяют все ID в один шаблон. `status` хранит конкретный код ответа.

| Панель | Источник и расчёт за минуту |
|---|---|
| p50, p95, p99 | `http_server_requests_seconds_bucket`. Граница `le` в секундах, самая маленькая — 10 мкс для быстрых ответов из памяти. Для каждого значения `le` складываются скорости прироста счётчиков выбранных подов. К результату применяется `histogram_quantile` с 0.50, 0.95 и 0.99 |
| RPS | Сумма `rate` по `http_server_requests_seconds_count`, запросов в секунду |
| Ошибки | Тот же счётчик с кодами 4xx/5xx и суммированием по `status`, ответов в секунду по каждому коду |

В общей гистограмме каждый запрос имеет одинаковый вес. Среднее двух готовых p95 потеряло бы информацию о количестве запросов и распределении задержек на каждом поде. Сначала берётся `rate` по отдельным рядам, чтобы учесть сброс счётчика при рестарте. Интерполяция внутри бакетов даёт оценку перцентиля. Без запросов в выбранном интервале перцентиль не определён.

## Как обновляется дашборд

[HandlersController](src/main/java/itmo/highload/items/HandlersController.java) читает реестр Spring MVC, выбирает бизнес-контроллеры и выдаёт пары `method` и `path`. [Dashboard](src/main/java/itmo/highload/tools/Dashboard.java) создаёт по три панели на пару. Оба фильтра допускают несколько значений и `All`. Условия применяются одновременно, поэтому для несовместимой пары `msk / 2` данных нет.

CLI получает учётные данные из окружения процесса, вызывает `POST /api/dashboards/db` с постоянным UID `items-http`, `overwrite=true` и `editable=false`. При проверке временный контроллер с `GET /probe` увеличил число панелей с 9 до 12. После возврата к трём маршрутам тот же UID снова содержал 9 панелей.

## Нагрузка и проверка

[Load](src/main/java/itmo/highload/tools/Load.java) чередует адреса и хранит свой последний созданный ID для каждого пода. За 120 секунд целевая суммарная частота линейно растёт с 4 до 30 запросов в секунду, затем поддерживается до остановки. В каждом цикле из 100 запросов к поду два имеют пустое имя и два ссылаются на отсутствующий ID. Сетевые ошибки учитываются отдельно.

На контрольном срезе минутного окна получилось 14,58 RPS для `msk / 1` и 14,55 RPS для `spb / 2`. При `All` сумма составила 29,13 RPS, в том числе 1,16 ошибочных ответа в секунду (4,0%). В трёх режимах выбора все 15 запросов панелей вернули данные. Абсолютные значения зависят от момента измерения.

[Гистограммы Prometheus](https://prometheus.io/docs/practices/histograms/) · [Micrometer](https://docs.micrometer.io/micrometer/reference/concepts/histogram-quantiles.html) · [API Grafana 12.1.1](https://github.com/grafana/grafana/blob/v12.1.1/docs/sources/developers/http_api/dashboard.md#create--update-dashboard)
