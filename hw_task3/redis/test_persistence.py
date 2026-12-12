import sys
from concurrent.futures import ThreadPoolExecutor

from redis import Redis

from rate_limiter import RateLimiter


client = Redis(host="redis", port=6379)
limiter = RateLimiter(client, limit=100, window_seconds=600)

USER_ID = "persistence-test"
KEY = f"rate_limit:{USER_ID}"

mode = sys.argv[1]

if mode == "before":
    client.delete(KEY)

    with ThreadPoolExecutor(max_workers=20) as executor:
        results = list(
            executor.map(limiter.check, [USER_ID] * 1000)
        )

    allowed = sum(result["allowed"] for result in results)

    print("=== Before Redis restart ===")
    print("Total requests: 1000")
    print(f"Allowed: {allowed}")
    print(f"Rejected: {1000 - allowed}")
    print(f"Counter: {client.get(KEY).decode()}")
    print(f"TTL: {client.ttl(KEY)}s")

    assert allowed == 100
    assert int(client.get(KEY)) == 1000
    assert client.ttl(KEY) > 0

elif mode == "after":
    print("=== After Redis restart ===")

    assert client.exists(KEY), "Counter lost after restart"

    count = int(client.get(KEY))
    ttl = client.ttl(KEY)

    print(f"Restored counter: {count}")
    print(f"Restored TTL: {ttl}s")

    assert count == 1000
    assert ttl > 0

    result = limiter.check(USER_ID)

    print(f"New request allowed: {result['allowed']}")
    print(f"New counter: {result['count']}")

    assert not result["allowed"]
    assert result["count"] == 1001

    print("\nPASS: Rate limit survived Redis restart")

else:
    raise ValueError(f"Unknown mode: {mode}")
