import os
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

from redis import Redis

from rate_limiter import RateLimiter


REDIS_HOST = os.getenv("REDIS_HOST", "redis")
USERS = 50
REQUESTS_PER_USER = 200
LIMIT = 100
WINDOW_SECONDS = 60
WORKERS = 20

client = Redis(host=REDIS_HOST, port=6379)
limiter = RateLimiter(client, LIMIT, WINDOW_SECONDS)

run_id = uuid4().hex[:8]

users = [
    f"{run_id}:user-{i}"
    for i in range(USERS)
]

requests = [
    user_id
    for _ in range(REQUESTS_PER_USER)
    for user_id in users
]


def make_request(user_id):
    result = limiter.check(user_id)
    return user_id, result["allowed"]


def main():
    client.ping()

    print("=== Rate Limiter Load Test ===")
    print(f"Users: {USERS}")
    print(f"Concurrent workers: {WORKERS}")
    print(f"Requests per user: {REQUESTS_PER_USER}")
    print(f"Limit: {LIMIT} requests / {WINDOW_SECONDS}s")
    print(f"Total requests: {len(requests)}")

    started = time.perf_counter()

    with ThreadPoolExecutor(max_workers=WORKERS) as executor:
        results = list(executor.map(make_request, requests))

    elapsed = time.perf_counter() - started

    allowed = Counter()
    rejected = Counter()

    for user_id, is_allowed in results:
        if is_allowed:
            allowed[user_id] += 1
        else:
            rejected[user_id] += 1

    print("\n=== Results ===")
    print(f"Allowed: {sum(allowed.values())}")
    print(f"Rejected: {sum(rejected.values())}")
    print(f"Duration: {elapsed:.3f}s")
    print(f"Throughput: {len(requests) / elapsed:.2f} ops/s")

    print("\n=== Validation ===")

    assert elapsed < WINDOW_SECONDS, "Test exceeded rate limit window"

    for user_id in users:
        assert allowed[user_id] == LIMIT
        assert rejected[user_id] == REQUESTS_PER_USER - LIMIT

    print("PASS: Every user received exactly 100 allowed requests")
    print("PASS: Every user received exactly 100 rejected requests")
    print("PASS: No rate limit violations under concurrent load")

    print("\n=== Sample Redis key ===")

    sample_key = f"rate_limit:{users[0]}"

    print(f"Key: {sample_key}")
    print(f"Counter: {client.get(sample_key).decode()}")
    print(f"TTL: {client.ttl(sample_key)}s")


if __name__ == "__main__":
    main()
