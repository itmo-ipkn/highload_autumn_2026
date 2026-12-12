import os

from redis.asyncio import Redis

_redis: Redis | None = None


def _redis_url() -> str:
    return os.getenv("REDIS_URL")


async def get_redis() -> Redis:
    global _redis
    if _redis is None:
        _redis = Redis.from_url(_redis_url(), decode_responses=True)
    return _redis


async def close_redis() -> None:
    global _redis
    if _redis is not None:
        await _redis.aclose()
        _redis = None
