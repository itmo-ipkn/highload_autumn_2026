#!/usr/bin/env python3
"""Часть 3: rate limiter на INCR + EXPIRE под нагрузкой.

Сценарий: фиксированное окно. Клиент делает INCR key; если результат == 1,
ставится EXPIRE key TTL; если INCR превысил лимит — запрос отклоняется.

Гипотеза: при лимите 5 запросов/10 сек на пользователя из 10 000 попыток
успешно пройдёт примерно 5 * (10 000 / 10 сек) / 10 сек * 10 = ~10 000 / 2,
т.е. около 50% будет отклонено; Redis при этом держит ~10 000+ op/s,
latency p99 < 5 мс на локальном контейнере.
"""
import os
import time

import redis

OPS = int(os.environ.get("OPS", "10000"))
LIMIT = 5        # максимум запросов в окно
WINDOW = 10      # окно в секундах
USERS = 20       # сколько разных ключей-пользователей

r = redis.Redis(
    host=os.environ.get("REDIS_HOST", "redis"),
    port=6379,
    decode_responses=True,
)

allowed = 0
denied = 0
latencies = []
t_start = time.perf_counter()

for i in range(OPS):
    user = i % USERS
    key = f"rl:{user}"
    t0 = time.perf_counter_ns()
    n = r.incr(key)
    if n == 1:
        r.expire(key, WINDOW)
    latencies.append((time.perf_counter_ns() - t0) / 1_000_000)
    if n <= LIMIT:
        allowed += 1
    else:
        denied += 1

elapsed = time.perf_counter() - t_start
latencies.sort()

def pct(p: float) -> float:
    return latencies[min(int(len(latencies) * p), len(latencies) - 1)]

report = f"""
=== Redis rate limiter (INCR + EXPIRE) load test ===
Operations attempted : {OPS}
Allowed              : {allowed}
Denied               : {denied}
Deny ratio           : {denied / OPS * 100:.2f} %
Elapsed              : {elapsed:.2f} s
Throughput           : {OPS / elapsed:.0f} ops/s

Latency (ms):
  p50 = {pct(0.50):.3f}
  p95 = {pct(0.95):.3f}
  p99 = {pct(0.99):.3f}
  max = {latencies[-1]:.3f}

Redis INFO:
  used_memory_human = {r.info('memory')['used_memory_human']}
  maxmemory_human   = {r.info('memory')['maxmemory_human']}
  evicted_keys      = {r.info('stats')['evicted_keys']}
  keyspace_hits     = {r.info('stats')['keyspace_hits']}
  keyspace_misses   = {r.info('stats')['keyspace_misses']}
  aof_enabled       = {r.config_get('appendonly')['appendonly']}
"""
print(report)

with open("/out/5_redis_load_report.txt", "w") as f:
    f.write(report)
