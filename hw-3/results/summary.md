### Часть 1: Hadoop

* файл: 250.0 M, блоков: 8

```text
счётчик                          без combiner     с combiner
Launched map tasks                          8              8
Map input records                   5 674 329      5 674 329
Map output records                  5 662 778      5 662 778
Map output materialized bytes      73 104 745            968
Combine input records                       0      5 662 778
Combine output records                      0             40
Spilled Records                    11 325 556             80
Reduce shuffle bytes               73 104 745            968
Reduce input groups                         5              5
Reduce input records                5 662 778             40
Reduce output records                       5              5
BAD_LINES                              11 550         11 550
elapsed_s                                  32             29

с combiner в reduce пришло в 141 569 раз меньше записей
```

### Часть 1: отказ DataNode

```text
[14:53:54] старт: живых DataNode 3, under-replicated 0, md5 по манифесту 855e03717653ae70db3185783ae4a256
[14:53:54] docker compose stop datanode-3
[14:53:55] сразу после стопа: живых 3, under-replicated 0
[14:54:00] чтение файла: 1 с, код 0, 262144022 байт, md5 совпадает, расхождение с копией: нет; WARN/ERROR в логе клиента: 0 (3a-read-just-stopped.err)
[14:55:22] NumLiveDataNodes = 2 через 88 с после стопа
[14:55:56] блоки встали в очередь: under-replicated 17 через 122 с после стопа
[14:56:01] чтение файла: 1 с, код 0, 262144022 байт, md5 совпадает, расхождение с копией: нет; WARN/ERROR в логе клиента: 0 (3b-read-dead.err)
[14:56:35] задача MapReduce при 2 из 3 DataNode: OK: результат и счётчики совпадают с манифестом
[14:56:36] выход задачи: Under-replicated blocks: 1 (100.0 %)
[14:56:36] docker compose start datanode-3
[14:56:39] datanode-3 снова живой через 3 с
[14:56:43] under-replicated 0 ещё через 4 с
[14:58:37] datanode-3 снова остановлен, через 110 с under-replicated 21
[14:58:38] volume hw3_dn3 удалён, datanode-3 поднят с пустым диском
[14:58:41] datanode-3 живой через 2 с, under-replicated 21
[14:59:04] все реплики скопированы на пустой datanode-3 через 26 с после старта
```

### Часть 2: ClickHouse

* строк в events: 10 000 000, q1 - 10 920 строк
* analyst_ro: sha256_password, INSERT - ACCESS_DENIED, readonly - READONLY, квота - запрос 93 в цикле получил QUOTA_EXCEEDED

### Часть 3: Redis

* без блокировки: 323 из 10000, потеряно 9677 (96.8 %)
* с блокировкой: 10000 из 10000, 550 секций/с, ожидание p50/p95/p99/max 59.6 / 266.9 / 408.2 / 900.4 мс
* пауза владельца: B (токен 2)  <- запись A отклонена

