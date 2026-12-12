"""Нагрузочный прогон rate limiter'а.

--mode limit  (по умолчанию): THREADS потоков DURATION секунд без пауз шлют запросы от USERS
              пользователей. Проверяется, что ни в одном окне ни один пользователь не получил
              больше LIMIT разрешённых запросов.
--mode flood: поток запросов от FLOOD_USERS уникальных пользователей (каждый — новый ключ с TTL)
              переполняет maxmemory. Показывает, как ведёт себя политика вытеснения.
"""
import argparse
import os
import random
import threading
import time
from collections import Counter

import redis

from ratelimit import RateLimiter

REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379/0")


def percentile(sorted_values: list[float], p: float) -> float:
    return sorted_values[min(len(sorted_values) - 1, int(len(sorted_values) * p))]


def run_limit(args: argparse.Namespace) -> None:
    client = redis.Redis.from_url(REDIS_URL)
    client.flushdb()
    limiter = RateLimiter(client, args.limit, args.window)
    users = [f"user-{i:02d}" for i in range(args.users)]

    allowed: Counter = Counter()    # (user, окно) -> сколько запросов пропущено
    rejected: Counter = Counter()   # (user, окно) -> сколько отклонено
    latencies: list[float] = []
    lock = threading.Lock()
    deadline = time.time() + args.duration

    def worker(seed: int) -> None:
        rng = random.Random(seed)
        local_allowed: Counter = Counter()
        local_rejected: Counter = Counter()
        local_lat: list[float] = []
        while time.time() < deadline:
            user = rng.choice(users)
            started = time.perf_counter()
            ok, window = limiter.allow(user)
            local_lat.append(time.perf_counter() - started)
            (local_allowed if ok else local_rejected)[(user, window)] += 1
        with lock:
            allowed.update(local_allowed)
            rejected.update(local_rejected)
            latencies.extend(local_lat)

    started = time.time()
    threads = [threading.Thread(target=worker, args=(i,)) for i in range(args.threads)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    elapsed = time.time() - started

    total_allowed, total_rejected = sum(allowed.values()), sum(rejected.values())
    total = total_allowed + total_rejected
    latencies.sort()
    windows = sorted({w for _, w in list(allowed) + list(rejected)})

    print(f"Rate limiter: не больше {args.limit} запросов за {args.window} с на пользователя (INCR + EXPIRE)")
    print(f"Нагрузка: {args.threads} потоков, {args.users} пользователей, {args.duration} с\n")
    print(f"{'окно':>4} {'запросов':>9} {'пропущено':>10} {'отклонено':>10} {'макс. пропущено на польз.':>26}")
    for i, w in enumerate(windows, 1):
        a = sum(c for (_, win), c in allowed.items() if win == w)
        r = sum(c for (_, win), c in rejected.items() if win == w)
        peak = max((c for (_, win), c in allowed.items() if win == w), default=0)
        print(f"{i:>4} {a + r:>9} {a:>10} {r:>10} {peak:>26}")

    violations = sum(1 for c in allowed.values() if c > args.limit)
    print(f"\nВсего запросов:   {total}  ({total / elapsed:,.0f} запросов/с)".replace(",", " "))
    print(f"Пропущено:        {total_allowed}  ({100 * total_allowed / total:.2f} %)")
    print(f"Отклонено (429):  {total_rejected}  ({100 * total_rejected / total:.2f} %)")
    print(f"Задержка allow(): p50 {percentile(latencies, 0.5) * 1000:.2f} мс, "
          f"p99 {percentile(latencies, 0.99) * 1000:.2f} мс")
    print(f"Пар (пользователь, окно) с превышением лимита: {violations} из {len(allowed)}")
    print("RESULT:", "OK" if violations == 0 else "FAIL")


def run_flood(args: argparse.Namespace) -> None:
    client = redis.Redis.from_url(REDIS_URL)
    client.flushdb()
    client.config_resetstat()
    limiter = RateLimiter(client, args.limit, args.flood_window)
    policy = client.config_get("maxmemory-policy")["maxmemory-policy"]
    maxmemory = int(client.config_get("maxmemory")["maxmemory"])

    print(f"Поток запросов от {args.flood_users} уникальных пользователей, окно {args.flood_window} с")
    print(f"maxmemory = {maxmemory / 2**20:.0f} МБ, maxmemory-policy = {policy}\n")
    print(f"{'запросов':>9} {'ключей':>8} {'память, МБ':>11} {'вытеснено':>10} {'истекло':>8} {'ошибок OOM':>11}")

    oom_errors = sent = 0
    batch = 1000
    now = time.time()
    for start in range(0, args.flood_users, batch):
        # Тот же INCR + EXPIRE, что и в RateLimiter.allow, но пачкой: иначе 64 МБ заполнялись бы минуты.
        pipe = client.pipeline(transaction=False)
        for i in range(start, min(start + batch, args.flood_users)):
            key, _ = limiter.key(f"ip-{i:07d}", now)
            pipe.incr(key)
            pipe.expire(key, args.flood_window)
        results = pipe.execute(raise_on_error=False)
        oom_errors += sum(1 for r in results if isinstance(r, redis.ResponseError))
        sent += batch
        if sent % (args.flood_users // 10) == 0:
            info = client.info()
            print(f"{sent:>9} {client.dbsize():>8} {info['used_memory'] / 2**20:>11.1f} "
                  f"{info['evicted_keys']:>10} {info['expired_keys']:>8} {oom_errors:>11}")

    info = client.info()
    print(f"\nИтог: в Redis осталось {client.dbsize()} ключей из {args.flood_users}, "
          f"вытеснено {info['evicted_keys']}, ошибок OOM {oom_errors}")
    client.flushdb()


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--mode", choices=["limit", "flood"], default="limit")
    p.add_argument("--limit", type=int, default=100)
    p.add_argument("--window", type=int, default=5)
    p.add_argument("--users", type=int, default=20)
    p.add_argument("--threads", type=int, default=8)
    p.add_argument("--duration", type=int, default=20)
    p.add_argument("--flood-users", type=int, default=1_000_000)
    p.add_argument("--flood-window", type=int, default=3600)
    args = p.parse_args()
    run_limit(args) if args.mode == "limit" else run_flood(args)


if __name__ == "__main__":
    main()
