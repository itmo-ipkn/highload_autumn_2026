## Что сделано
* **Part 1 (Hadoop/HDFS):** 1 NameNode + 3 DataNode на `apache/hadoop:3.4.1`,
  `dfs.replication=3`, `dfs.blocksize=16 MiB`, генератор CSV >200 MiB на Java,
  MapReduce-задача на Java с пользовательским счётчиком битых строк и Combiner,
  сравнение счётчиков, эксперимент с остановкой DataNode и восстановлением репликации.
* **Part 2 (ClickHouse):** фиксированная версия `24.8.14.39`, именованный volume,
  упорядоченные init-скрипты `01_/02_/03_`, MergeTree-таблица, `analyst_ro` с sha256-паролем,
  профилем и квотой, непустой пароль `default`, 10 000 000 строк и 3 аналитических запроса.
* **Part 3 (Redis):** AOF, `maxmemory`, `allkeys-lru`, многопоточный Java-нагрузочный
  тест (24 000 операций) для rate limiter на `INCR` + `EXPIRE`.

## Проверка
```bash
docker compose up -d --build
bash tools/run_resilience_experiment.sh
bash tools/run_ch_queries.sh
```

Скриншоты (по 3 на часть) в `screenshots/`, полные логи команд в `evidence/`,
скринкаст ≤ 1 мин: `screencast.mp4`. Подробности и гипотеза в `README.MD`.
