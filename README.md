# Принципы построения высоконагруженных систем

## Материалы лекций

- [Лекция 1. Введение в высоконагруженные системы](lecture-01/L1.Introduction.pdf) (1 октября 2026)  
  Нагрузка, latency, throughput, RPS/QPS, concurrency, percentile-распределения, tail latency, SLA/SLO/SLI.

- [Лекция 2. Очереди и пределы производительности](lecture-02/L2.Queues.pdf) (8 октября 2026)  
  Закон Литтла, arrival/service rate, utilization, M/M/1, M/M/c, saturation, bursty traffic.

- [Лекция 3. Масштабирование](lecture-03/L3.Scaling.pdf) (15 октября 2026)  
  Закон Амдала, Universal Scalability Law, contention, vertical/horizontal scaling, bottleneck, capacity planning.

- [Лекция 4. Фундаментальные ограничения распределённых систем для highload](lecture-04/L4.Scaling.pdf) (22 октября 2026, 29 октября 2026)  
  CAP, PACELC, репликация, consistency, quorum, consensus на обзорном уровне.

- [Лекция 5. Архитектура высоконагруженных систем](lecture-05/L5.Architecture.pdf) (30 октября 2026, 5 ноября)  
  Load balancing, caching, batching, очереди, sharding, hot partitions, архитектурные trade-offs.

- [Лекция 6. Хранилища, очереди и брокеры сообщений](lecture-06/L6.Storage.pdf) (12 ноября 2026)  
  Redis, RabbitMQ, Kafka, B-tree, LSM-tree, I/O, read/write amplification.

- [Лекция 7. Устойчивость и управление нагрузкой](lecture-07/L7.Sustainability.pdf) (19 ноября 2026)  
  Backpressure, rate limiting, timeout, retry, circuit breaker, load shedding, bulkhead, graceful degradation.

- [Лекция 8. Системы, ориентированные на пропускную способность](lecture-08/L8.Throughout.pdf) (26 ноября 2026)  
  Batch processing, MapReduce, Spark, YTsaurus, partitioning, shuffle, data/task parallelism, CPU/GPU.

- [Лекция 9. Тестирование высоконагруженных систем](lecture-09/L9.Testing.pdf) (03 декабря 2026)  
  Open/closed workload, load/stress/spike/soak testing, benchmarking, coordinated omission, fault injection.

- [Лекция 10. Тестирование высоконагруженных систем](lecture-10/L10.Latency.pdf) (10 декабря 2026)  
  Event-driven, async I/O, epoll/io_uring, C10K/C10M, lock-free/wait-free, NUMA, cache locality, false sharing, GC, kernel bypass.


## Материалы семинаров, осень 2026.

- [Семинар 1. Мониторинг высоконагруженных систем](seminar-01/README.md)  (2 октября 2026)
- [Семинар 5. REST API, gRPC, балансировка и кэширование](seminar-05/README.md) (6 ноября 2026)
- [Семинар 6. Kafka и RabbitMQ](seminar-06/README.md) (13 ноября 2026)
- [Семинар 7. Паттерны устойчивости](seminar-07/README.md) (20 ноября 2026)
- [Семинар 8. Системы работы с большими данными](seminar-08/README.md) (27 ноября 2026)
- [Семинар 9. Эксплуатация высоконагруженных систем](seminar-09/README.md) (11 декабря 2026)

## Начало работы

```bash
git clone https://github.com/itmo-ipkn/highload_autumn_2026.git
cd highload_autumn_2026/seminar-01
```

Первый семинар запускается локально с Docker Compose. Начните с `seminar-01/README.md`; команды запуска и экспериментов выполняются из `seminar-01/lab` на вашем компьютере.

Выполнено ДЗ1 в https://github.com/ArNokh305/HighloadHW1
Выполнено ДЗ2 в https://github.com/ArNokh305/HighloadHW2
