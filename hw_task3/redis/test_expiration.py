import time
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

from redis import Redis

from rate_limiter import RateLimiter


client = Redis(host="redis", port=6379)
limiter = RateLimiter(client, limit=100, window_seconds=3)

user_id = f"expiration:{uuid4().hex[:8]}"
key = f"rate_limit:{user_id}"

print("=== Rate Limiter Expiration Test ===")
print("Limit: 100 requests / 3s")

with ThreadPoolExecutor(max_workers=20) as executor:
    results = list(
        executor.map(limiter.check, [user_id] * 1000)
    )

allowed = sum(result["allowed"] for result in results)

print("\n=== Before expiration ===")
print("Total requests: 1000")
print(f"Allowed: {allowed}")
print(f"Rejected: {1000 - allowed}")
print(f"Counter: {client.get(key).decode()}")
print(f"TTL: {client.ttl(key)}s")

assert allowed == 100

print("\nWaiting for window expiration...")
time.sleep(4)

print("\n=== After expiration ===")
print(f"Key exists: {bool(client.exists(key))}")

assert not client.exists(key)

result = limiter.check(user_id)

print(f"New request allowed: {result['allowed']}")
print(f"New counter: {result['count']}")
print(f"Remaining: {result['remaining']}")
print(f"New TTL: {result['retry_after']}s")

assert result["allowed"]
assert result["count"] == 1

print("\nPASS: Rate limit resets after expiration")
