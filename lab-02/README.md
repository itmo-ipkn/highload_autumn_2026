# Лабораторная работа 02 — очередь событий на Kafka

## Структура проекта

```
docker-compose.yaml - compose файл с поднятием 3 kafka кластеров + 3 продюсеров + 3 консьюмеров
Dockerfile - сборка с помощью uv и kafka-python
env.defaults - файл с переменными
src/hw/ - исходные файлы
verify.py - скрипт для проверки
```

## Запуск

```bash
docker compose up -d
docker compose ps
docker compose logs --tail 20 consumer-2
```
# Удаление

```bash
docker compose  down -v
```

## Как работает verify

verify.py работает вместе с консьюмерами, он запускается внутри любого пода-консьюмера:

```bash
docker compose exec consumer-2 python /app/verify.py
orbitiumnos  2026-11-27 21:05:55 UTC
sink записей: 3875 dlt записей: 75
  pod 1: proc=1176 dupl=0 dlt=21
  pod 2: proc=1524 dupl=0 dlt=27
  pod 3: proc=1175 dupl=0 dlt=25
проверка 1: 0 записей
проверка 2: 0 дублей
проверка 3: 0 записей
ИТОГ: PASS
```

## Переменные окружения

| Переменная | Значение | По умолчанию |
| --- | --- | --- |
| GITHUB_LOGIN | выводится первой строкой в verify | username |
| KEY_MODE | user_id (ключ сообщения = user_id) или none (без ключа, эксперименты 4.3/4.4) | user_id |
| PROCESSING_DELAY_MS | эмуляция работы на событие в консьюмере | 20 |
| EVENTS_PER_SEC | событий в секунду на один под-продюсер | 5 |
| USERS_PER_POD | сколько user_id владеет один под-продюсер | 50 |
| POD_INDEX | 1..3, задаётся каждому поду в compose (определяет диапазон user_id) | — |

## Проведение тестирования и экспериментов

### Проверка работы кластеров

docker-compose.yaml запускает три брокера apache/kafka:4.2.2 (broker-1,broker-2,broker-3) в
режиме KRaft: KAFKA_PROCESS_ROLES=broker,controller, один общий CLUSTER_ID, KAFKA_CONTROLLER_QUORUM_VOTERS=1@broker-1:9093,2@broker-2:9093,3@broker-3:9093

| Интерфейс | Listener | Advertised | Кто использует |
| --- | --- | --- | --- |
| внутри compose | `PLAINTEXT://0.0.0.0:9092` | `broker-N:9092` | продюсеры, консьюмеры |
| с хоста | `HOST://0.0.0.0:909N` (9091 / 9094 / 9095) | `localhost:909N` | хостовый CLI / хостовый python-клиент |

KAFKA_HEAP_OPTS="-Xmx512m -Xms256m" - ???
KAFKA_AUTO_CREATE_TOPICS_ENABLE=false

сервис init-topics создаёт топики
