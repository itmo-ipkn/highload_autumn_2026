from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, Request
from redis.asyncio import Redis

from constants import MAX_REQUESTS
from redis_client import get_redis, close_redis
from utils import check_rate_limit, client_id, window_key

@asynccontextmanager
async def lifespan(app: FastAPI):
    yield
    await close_redis()


app = FastAPI(lifespan=lifespan)


@app.get("/health")
async def health(redis: Redis = Depends(get_redis)):
    await redis.ping()
    return {"status": "ok"}


@app.get("/limited")
async def limited(
    request: Request,
    redis: Redis = Depends(get_redis),
):
    await check_rate_limit(redis, client_id(request))
    return {"message": "ok"}


@app.get("/limited/stats")
async def limited_stats(
    request: Request,
    redis: Redis = Depends(get_redis),
):
    key = window_key(client_id(request))
    raw = await redis.get(key)
    ttl = await redis.ttl(key)
    return {
        "key": key,
        "count": int(raw) if raw else 0,
        "ttl_seconds": ttl,
        "limit": MAX_REQUESTS,
    }
