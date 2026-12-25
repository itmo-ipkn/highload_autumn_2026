# Мониторинг Items API в Grafana

Сервис на FastAPI работает в двух экземплярах. Каждый хранит записи в памяти до перезапуска. Для чтения и обновления записи необходимо обращаться к тому экземпляру, где она создана.

## Запуск

Для запуска необходимы Docker и Docker Compose. В корне проекта нужно создать `.env` из примера и запустить стек.

```bash
cp .env.example .env
docker compose up
```

Данные появятся на [дашборде Items API](http://localhost:3000/d/items-api/items-api) через 2–3 минуты. Логин и пароль для первого входа задаются в `.env` переменными `GF_SECURITY_ADMIN_USER` и `GF_SECURITY_ADMIN_PASSWORD`.

| Сервис | Адрес по умолчанию |
|---|---|
| Приложение, dc1, под 1 | http://localhost:8000 |
| Приложение, dc2, под 2 | http://localhost:8001 |
| Prometheus | http://localhost:9090/targets |
| Grafana | http://localhost:3000 |

Порты привязаны к `127.0.0.1`. Для доступа к Grafana и Prometheus на удалённом сервере необходимо открыть SSH-туннель с локальной машины.

```bash
ssh -L 3000:127.0.0.1:3000 -L 9090:127.0.0.1:9090 user@server
```

## Проверка API

Для проверки необходимо создать запись и указать в переменной `id` номер из ответа POST. Для отсутствующей записи GET и PUT возвращают 404.

```bash
curl -s http://localhost:8000/items -H 'Content-Type: application/json' -d '{"name":"Laptop"}'
id=1  # пример ID из ответа
curl -s "http://localhost:8000/items/$id"
curl -s -X PUT "http://localhost:8000/items/$id" -H 'Content-Type: application/json' -d '{"name":"Keyboard"}'
```

Служебные ручки исключены из статистики запросов.

| Путь | Назначение |
|---|---|
| [GET /health](http://localhost:8000/health) | Проверка готовности сервиса |
| [GET /handlers](http://localhost:8000/handlers) | Список методов и шаблонов путей |
| [GET /metrics](http://localhost:8000/metrics) | Метрики в формате Prometheus |

## Метрики

[Middleware](app/metrics.py) собирает метрики запросов. Prometheus опрашивает оба экземпляра каждые 5 секунд.

| Метрика | Тип | Значение |
|---|---|---|
| `http_requests_total` | Counter | Число запросов по кодам ответа |
| `http_request_duration_seconds` | Histogram | Распределение времени обработки в секундах |

Общие лейблы обеих метрик:

- `pod_id` и `datacenter` — номер пода и датацентр из переменных `POD_ID` и `DATACENTER`.
- `method` и `route` — HTTP-метод и шаблон пути, например `GET` и `/items/{id}`.

У счётчика есть дополнительный лейбл `status_code`. Для расчёта RPS суммируются скорости роста счётчиков по выбранным подам. Ошибки в секунду рассчитываются отдельно для каждого кода 4xx и 5xx.

Для задержки выбрана гистограмма. Усреднение P95 отдельных подов не даёт общего P95. Гистограмма позволяет суммировать бакеты с одинаковой верхней границей `le` по всем выбранным подам и вычислить P50, P95 и P99 по общему распределению.

Пример расчёта P95 для `GET /items/{id}` за минуту:

```promql
histogram_quantile(
  0.95,
  sum by (le) (
    rate(http_request_duration_seconds_bucket{job="items", method="GET", route="/items/{id}"}[1m])
  )
)
```

## Дашборд

Grafana подключает Prometheus через [provisioning](grafana/provisioning/datasources/prometheus.yml) с UID `prometheus`. [Генератор](dashboard/generate.py) получает список ручек из `/handlers` и для каждой создаёт три графика — задержка, RPS и ошибки по кодам. Фильтры Datacenter и Pod поддерживают множественный выбор и All.

Редактирование в Grafana отключено. Генератор обновляет дашборд `items-api` при изменении SHA-256 конфигурации. После изменения шаблона достаточно повторно запустить генератор.

```bash
docker compose run --rm --no-deps dashboard
```

После добавления ручки необходимо пересобрать приложение командой `docker compose up -d --build`.

## Нагрузка и остановка

[Сценарий k6](load/items.js) запускается после успешного завершения генератора (`Exited (0)`). За две минуты нагрузка растёт с 4 до 30 RPS и распределяется поровну между экземплярами. На каждом из них 4% запросов намеренно вызывают ошибки 404 и 422.

| Действие | Команда |
|---|---|
| Остановить нагрузку | `docker compose stop load` |
| Возобновить нагрузку | `docker compose start load` |
| Остановить стек с сохранением данных Prometheus и Grafana | `docker compose down` |
