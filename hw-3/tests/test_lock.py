"""Блокировка против настоящего Redis: REDIS_URL, без него тесты пропускаются."""

import asyncio
import os

import pytest

aioredis = pytest.importorskip("redis.asyncio")
URL = os.environ.get("REDIS_URL")
pytestmark = pytest.mark.skipif(not URL, reason="нужен REDIS_URL")

import lock_load  # noqa: E402


def run(coro_fn):
    async def wrapper():
        r = aioredis.from_url(URL, decode_responses=True)
        try:
            await r.flushdb()
            return await coro_fn(r)
        finally:
            await r.aclose()

    return asyncio.run(wrapper())


def test_acquire_release_fencing():
    async def scenario(r):
        lock = lock_load.Lock(r, 1000)
        t1 = await lock.try_acquire("a")
        assert t1 == 1
        assert await lock.try_acquire("b") == 0
        assert not await lock.release("b")  # чужой лок не снимается
        assert await lock.fenced_write(t1, "x")
        assert await lock.release("a")
        t2 = await lock.try_acquire("b")
        assert t2 == 2
        assert await lock.fenced_write(t2, "y")
        assert not await lock.fenced_write(t1, "stale")
        assert await r.hget(lock_load.STORE, "value") == "y"

    run(scenario)


def test_lock_mode_exact():
    rep = run(lambda r: lock_load.run_lock(r, workers=10, iterations=30, ttl_ms=1000))
    assert rep["ok"], rep
    assert rep["итоговое значение"] == 300


def test_pause_mode_rejects_stale_owner():
    rep = run(lambda r: lock_load.run_pause(r, ttl_ms=200, pause_ms=600))
    assert rep["ok"], rep
