#!/usr/bin/env python3
"""
Redis Rate Limiter (fixed window counter pattern).
----------------------------------------------
Ограничитель частоты запросов на INCR + EXPIRE.

Ключ:   rl:{user_id}:{window}, window = floor(now / WINDOW_SIZE)
Логика: INCR; если это первый запрос в окне (результат == 1) — EXPIRE.
        Запрос разрешён, пока счётчик <= MAX_REQUESTS.

INCR и EXPIRE выполняются ОДНИМ Lua-скриптом (атомарно). Иначе при падении
процесса между командами ключ остался бы без TTL и пользователь был бы
заблокирован навсегда.

Нагрузочный тест — многопоточный: несколько воркеров одновременно долбят
одних и тех же пользователей, что проверяет атомарность счётчика.

Использование:
    python3 rate_limiter.py [num_users] [requests_per_user] [workers]
"""

import sys
import time
from concurrent.futures import ThreadPoolExecutor

import redis

# --- Конфигурация ---
REDIS_HOST = "127.0.0.1"
REDIS_PORT = 6379
REDIS_PASSWORD = "redis_secure_password_2026"

MAX_REQUESTS = 100       # лимит запросов на окно
WINDOW_SIZE = 60         # размер окна в секундах

# Атомарный INCR + EXPIRE. Возвращает новое значение счётчика.
RATE_LIMIT_LUA = """
local current = redis.call('INCR', KEYS[1])
if current == 1 then
    redis.call('EXPIRE', KEYS[1], ARGV[1])
end
return current
"""


def get_redis():
    return redis.Redis(
        host=REDIS_HOST,
        port=REDIS_PORT,
        password=REDIS_PASSWORD,
        decode_responses=True,
        socket_timeout=5,
    )


def check_rate_limit(r: redis.Redis, user_id: str, window: int):
    """Проверка лимита. Возвращает (allowed, current_count, error)."""
    key = f"rl:{user_id}:{window}"
    try:
        current = r.eval(RATE_LIMIT_LUA, 1, key, WINDOW_SIZE)
    except redis.RedisError as exc:
        # Fail-closed: при недоступности Redis запрос считаем отклонённым.
        return False, -1, str(exc)
    return current <= MAX_REQUESTS, current, None


def wait_for_window_start():
    """Тест должен целиком попасть в одно окно, иначе лимит сбросится."""
    remain = WINDOW_SIZE - (time.time() % WINDOW_SIZE)
    print(f"Waiting {remain:.1f}s for the next {WINDOW_SIZE}s window...")
    time.sleep(remain + 0.5)


def run_load_test(r: redis.Redis, num_users: int, requests_per_user: int, workers: int):
    print(f"\n{'=' * 62}")
    print("Redis Rate Limiter — concurrent load test")
    print(f"{'=' * 62}")
    print(f"Users:              {num_users}")
    print(f"Requests per user:  {requests_per_user}")
    print(f"Total requests:     {num_users * requests_per_user}")
    print(f"Workers (threads):  {workers}")
    print(f"Limit:              {MAX_REQUESTS} req / {WINDOW_SIZE}s")
    print(f"{'=' * 62}")

    wait_for_window_start()
    window = int(time.time()) // WINDOW_SIZE

    # Общий пул запросов, перемешанный между пользователями.
    jobs = [(f"user_{u:04d}",) for u in range(1, num_users + 1)
            for _ in range(requests_per_user)]

    results = {}
    errors = []
    lock = __import__("threading").Lock()

    def worker(job):
        user_id, = job
        allowed, count, err = check_rate_limit(r, user_id, window)
        with lock:
            if err:
                errors.append(err)
            st = results.setdefault(user_id, {"allowed": 0, "denied": 0})
            st["allowed" if allowed else "denied"] += 1

    start_time = time.time()
    with ThreadPoolExecutor(max_workers=workers) as pool:
        list(pool.map(worker, jobs))
    elapsed = time.time() - start_time

    allowed = sum(s["allowed"] for s in results.values())
    denied = sum(s["denied"] for s in results.values())
    total = allowed + denied

    # Каждый пользователь не должен получить больше лимита в одном окне.
    violations = [(u, s["allowed"]) for u, s in results.items()
                  if s["allowed"] > MAX_REQUESTS]

    print(f"\nElapsed:            {elapsed:.2f}s")
    print(f"Total requests:     {total}")
    print(f"Allowed:            {allowed}")
    print(f"Denied:             {denied}")
    print(f"Throughput:         {total / elapsed:,.0f} req/s")
    print(f"Errors:             {len(errors)}")
    print(f"Limit violations:   {len(violations)}"
          + (f"  {violations[:3]}" if violations else "  (OK)"))

    print("\nSample results (first 5 users):")
    print("-" * 50)
    print(f"{'User':<15}{'Allowed':<10}{'Denied':<10}{'Total':<10}")
    print("-" * 50)
    for uid in sorted(results)[:5]:
        s = results[uid]
        print(f"{uid:<15}{s['allowed']:<10}{s['denied']:<10}"
              f"{s['allowed'] + s['denied']:<10}")

    keys = list(r.scan_iter("rl:*", count=1000))
    print(f"\nRedis keys created: {len(keys)}")
    for key in keys[:3]:
        print(f"  {key} = {r.get(key)}, TTL = {r.ttl(key)}s")

    print(f"\n{'=' * 62}\n")
    return {"total": total, "allowed": allowed, "denied": denied,
            "elapsed": elapsed, "violations": violations, "errors": errors}


if __name__ == "__main__":
    num_users = int(sys.argv[1]) if len(sys.argv) > 1 else 50
    requests_per_user = int(sys.argv[2]) if len(sys.argv) > 2 else 150
    workers = int(sys.argv[3]) if len(sys.argv) > 3 else 32

    r = get_redis()
    r.ping()
    print("Connected to Redis!")

    try:
        res = run_load_test(r, num_users, requests_per_user, workers)
    except redis.ConnectionError as exc:
        print(f"ERROR: Cannot connect to Redis: {exc}")
        print("Make sure Redis is running: docker compose up -d")
        sys.exit(1)

    if res["violations"] or res["errors"]:
        sys.exit(2)
