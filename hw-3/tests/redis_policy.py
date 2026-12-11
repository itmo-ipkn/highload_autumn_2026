"""Prove noeviction preserves the leaderboard when the memory limit is reached."""

import uuid

import redis


connection = redis.Redis(host="redis", socket_timeout=5)
before = connection.zrange("hw3:leaderboard", 0, -1, withscores=True)
assert len(before) == 8000
prefix = f"hw3:test:{uuid.uuid4()}:"
keys = []
rejected = False
try:
    for index in range(256):
        key = prefix + str(index)
        keys.append(key)
        try:
            connection.set(key, b"x" * (1024 * 1024))
        except redis.exceptions.OutOfMemoryError:
            rejected = True
            break
    assert rejected, "Expected maxmemory to reject a write"
    assert connection.zrange("hw3:leaderboard", 0, -1, withscores=True) == before
    assert connection.info("stats")["evicted_keys"] == 0
finally:
    if keys:
        connection.delete(*keys)
print(f"PASS: memory limit rejected write #{len(keys)}; all 8000 scores preserved; no evictions; test keys cleaned")
