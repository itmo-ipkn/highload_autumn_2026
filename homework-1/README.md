# Домашняя работа 1. Мониторинг

Сервис на Go с тремя ручками (`POST /items`, `GET /items/{id}`, `PUT /items/{id}`), сбором метрик в Prometheus, генератором дашборда Grafana и фоновой нагрузкой.

## Запуск

```bash
cp .env.example .env
docker compose up
```

После изменения кода образ нужно пересобрать: `docker compose up --build`.

Дашборд: http://localhost:3001/d/items-service, логин и пароль – `GRAFANA_ADMIN_USER` и `GRAFANA_ADMIN_PASSWORD` из `.env`.

| Порт | Сервис |
|------|--------|
| 3001 | Grafana |
| 9091 | Prometheus |
| 8091 | приложение, `pod-1`, `dc-1` |
| 8092 | приложение, `pod-2`, `dc-2` |

## Состав

- `cmd/app` – сервис
- `cmd/dashboard` – генератор дашборда
- `cmd/loadgen` – нагрузка
- `internal/items` – in-memory хранилище и обработчики
- `internal/metrics` – регистрация ручек и сбор метрик

## Метрики

| Метрика | Тип | Лейблы | Сигнал |
|---------|-----|--------|--------|
| `http_request_duration_seconds` | histogram | `pod`, `datacenter`, `method`, `path` | Latency |
| `http_requests_total` | counter | `pod`, `datacenter`, `method`, `path`, `code` | RPS, ошибки |

- `pod` – номер пода из `POD_ID`
- `datacenter` – датацентр из `DATACENTER`
- `method` и `path` – HTTP-метод и шаблон пути, например `GET` и `/items/{id}`
- `code` – код ответа

Метрики собираются middleware из `promhttp`, в которые ручка оборачивается при регистрации через `metrics.Router`. `/health`, `/metrics` и `/handlers` регистрируются в обход него и в метрики не попадают.

### Почему histogram

Перцентили нескольких подов нельзя сложить или усреднить, поэтому summary, который считает квантили внутри приложения, не подходит. Histogram отдает счетчики по бакетам с одинаковыми границами: их можно просуммировать по подам и датацентрам и посчитать перцентиль от суммы:

```
histogram_quantile(0.99, sum by (le) (rate(http_request_duration_seconds_bucket[1m])))
```

Точность ограничена шириной бакета. Хранилище находится в памяти и отвечает за микросекунды, поэтому бакеты начинаются с 10 мкс и удваиваются до ~5 с.

## Дашборд

Приложение отдает список ручек по `GET /handlers`:

```json
[{"method":"POST","path":"/items"},{"method":"GET","path":"/items/{id}"},{"method":"PUT","path":"/items/{id}"}]
```

Генератор читает этот список и создает дашборд через REST API Grafana. Новая ручка, зарегистрированная через `metrics.Router`, появится на дашборде после `docker compose up --build`.

## Нагрузка

`loadgen` за `RAMP_UP` поднимает нагрузку с 1 до `TARGET_RPS` суммарно, чередуя экземпляры, и держит ее до остановки стека. Около 20% запросов – `POST`, 20% – `PUT`, 60% – `GET`.

Ошибки:

- 404 – около 3% `GET` и `PUT` идут к несуществующим id
- 500 – приложение отвечает ошибкой с вероятностью `FAILURE_RATE`
