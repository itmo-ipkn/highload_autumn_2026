import os
from contextlib import asynccontextmanager
from typing import Annotated

from fastapi import FastAPI, HTTPException, Path
from redis.asyncio import Redis
from redis.exceptions import RedisError


LIMIT = 100
WINDOW_SECONDS = 30

redis = Redis(
    host=os.environ.get("REDIS_HOST", "localhost"),
    password=os.environ["REDIS_PASSWORD"],
    socket_timeout=2,
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    yield
    await redis.aclose()


app = FastAPI(lifespan=lifespan)


@app.post("/limited/{client_id}")
async def limited(client_id: Annotated[str, Path(pattern=r"^[a-zA-Z0-9_-]{1,64}$")]):
    key = f"api:rate-limit:{client_id}"
    try:
        async with redis.pipeline(transaction=True) as transaction:
            transaction.incr(key)
            transaction.expire(key, WINDOW_SECONDS, nx=True)
            transaction.ttl(key)
            count, _, ttl = await transaction.execute()
    except RedisError as exc:
        raise HTTPException(503, "Rate limiter is unavailable") from exc

    if count > LIMIT:
        raise HTTPException(429, "Rate limit exceeded", headers={"Retry-After": str(ttl)})

    return {"remaining": LIMIT - count}
