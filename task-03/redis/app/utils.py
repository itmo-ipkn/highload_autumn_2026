import time

from fastapi import HTTPException, Request

from constants import MAX_REQUESTS, WINDOW_SECONDS
from redis.asyncio import Redis

def client_id(request: Request) -> str:
    """Stable id per client; use a header in load tests for one shared bucket."""
    if test_id := request.headers.get("X-Client-Id"):
        return test_id
    if forwarded := request.headers.get("X-Forwarded-For"):
        return forwarded.split(",")[0].strip()
    if request.client:
        return request.client.host
    return "unknown"


def window_key(identifier: str) -> str:
    window = int(time.time()) // WINDOW_SECONDS
    return f"rl:{identifier}:{window}"


async def check_rate_limit(redis: Redis, identifier: str) -> None:
    key = window_key(identifier)
    count = await redis.incr(key)

    if count == 1:
        await redis.expire(key, WINDOW_SECONDS)
    if count > MAX_REQUESTS:
        raise HTTPException(
            status_code=429,
            detail={
                "error": "rate_limit_exceeded",
                "limit": MAX_REQUESTS,
                "window_seconds": WINDOW_SECONDS,
                "count": count,
            },
        )