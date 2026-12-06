# Redis Rate Limiter (Go)

## Summary

- `app` — HTTP-сервис, `GET /`.
- `redis` — Redis сервер.
- Идентификатор клиента — IP-адрес, извлечённый из `RemoteAddr`.
- По умолчанию разрешено 10 запросов на клиента за 60 секунд.
- При превышении лимита API возвращает `HTTP 429`.

## Запуск

```bash
# Сборка
docker compose up -d --build
```
Проверка:
```bash
# Отправить 11 запросов при RATE_LIMIT=10 при RATE_WINDOW=60
for i in {1..11}; do
  curl -i http://localhost:8080/
  echo ""
  sleep 1
done
```
![alt text](image.png)
![Скриншот 1](screenshots/limit_exceeded.png)

## Нагрузочный тест

По умолчанию тест отправляет 10 000 запросов с concurrency=100.
Ожидаемый результат: тест завершается до окончания текущего окна, не более 10 ответов `200`, остальные успешные ответы rate limiter — `429`, ошибок — 0.

```bash
docker compose up -d --build loadtest

docker compose logs loadtest
```

![Скриншот 2](screenshots/load_test_results.png)


# Проверка состояния Redis
```bash
docker compose exec redis redis-cli

SCAN 0 MATCH rl:* COUNT 100
GET <obtained_key>
TTL <obtained_key>
INFO memory
```

![Скриншот 3](screenshots/redis_state.png)
Контейнер `loadtest` выполнил 10 000 запросов.
TTL ключа составил 32 секунды — время до сброса счетчика.

Результаты `INFO memory`:
  - `used_memory_human`: 1.97 MB
  - `used_memory_peak_human`: 5.30 MB
  - `maxmemory_human`: 64 MB
  - `maxmemory_policy`: `noeviction`

## Redis: persistence и memory policy

Конфигурация в `docker-compose.yml`:

```yaml
command:
  - redis-server
  - --appendonly yes
  - --appendfsync everysec
  - --maxmemory 64mb
  - --maxmemory-policy noeviction
```

**Почему `noeviction`:** ключи rate limiter нельзя терять до конца окна. Политики `allkeys-lru`/`allkeys-lfu` могут вытеснить активный счетчик до окончания окна. Тогда следующий запрос создаст счетчик заново, и клиент потенциально получит дополнительный бюджет запросов. `volatile-*` тоже допускают вытеснение ключей с TTL, а у счетчиков TTL задан. `noeviction` сохраняет корректность лимита: при исчерпании памяти Redis вернёт ошибку записи, а сервис не пропускает новые запросы без проверки лимита и отвечает `503`. Компромисс — временная недоступность запросов при заполнении памяти; необходимо мониторить `used_memory`/`maxmemory`, ошибки OOM и счетчики отклонённых команд.

AOF persistence включен с `appendfsync everysec`, Redis сохраняет изменения в журнал AOF раз в секунду. При аварийном завершении процесса возможна потеря последних записей, которые еще не успели попасть на диск.
