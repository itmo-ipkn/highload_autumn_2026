"""Распределённая блокировка на Redis (SET NX PX) под нагрузкой.

Режимы:
  nolock  - воркеры делают GET + SET общего счётчика без блокировки: потерянные обновления;
  lock    - то же под блокировкой: счётчик ровно workers * iterations;
  pause   - владелец «засыпает» дольше TTL, лок забирает другой; запись старого
            владельца отклоняется по fencing-токену.

Блокировка:
  захват       - SET lock <owner> NX PX <ttl> и INCR fence одним Lua-скриптом,
                 токен растёт с каждым захватом;
  освобождение - Lua: DEL, только если в ключе ещё наш owner, иначе процесс с
                 истёкшим TTL снимет чужой лок;
  хранилище    - hash с value и token: запись с токеном меньше последнего отклоняется.
"""

import argparse
import asyncio
import contextlib
import os
import random
import statistics
import sys
import time
import uuid
from dataclasses import dataclass, field

import redis.asyncio as aioredis

LOCK = "hw3:lock:counter"
FENCE = "hw3:lock:counter:fence"
STORE = "hw3:store:counter"
NAIVE = "hw3:store:naive"
PLAIN = "hw3:counter:nolock"

ACQUIRE = """
if redis.call('SET', KEYS[1], ARGV[1], 'NX', 'PX', ARGV[2]) then
  return redis.call('INCR', KEYS[2])
end
return 0
"""

RELEASE = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
"""

FENCED_WRITE = """
local last = tonumber(redis.call('HGET', KEYS[1], 'token') or '0')
if tonumber(ARGV[1]) < last then
  return 0
end
redis.call('HSET', KEYS[1], 'token', ARGV[1], 'value', ARGV[2])
return 1
"""


class Lock:
    def __init__(self, r, ttl_ms: int):
        self.r = r
        self.ttl_ms = ttl_ms
        self._acquire = r.register_script(ACQUIRE)
        self._release = r.register_script(RELEASE)
        self._write = r.register_script(FENCED_WRITE)

    async def try_acquire(self, owner: str, ttl_ms: int = 0) -> int:
        """Fencing-токен при успехе, 0 - лок занят."""
        ttl = ttl_ms or self.ttl_ms
        return int(await self._acquire(keys=[LOCK, FENCE], args=[owner, ttl]))

    async def release(self, owner: str) -> bool:
        return bool(await self._release(keys=[LOCK], args=[owner]))

    async def fenced_write(self, token: int, value) -> bool:
        return bool(await self._write(keys=[STORE], args=[token, value]))


@dataclass
class Stats:
    done: int = 0
    attempts: int = 0
    busy: int = 0
    rejected: int = 0
    lost_lock: int = 0
    waits_ms: list = field(default_factory=list)


def pct(values: list, p: float) -> float:
    if not values:
        return 0.0
    s = sorted(values)
    return s[min(len(s) - 1, int(len(s) * p))]


async def total_commands(r) -> int:
    return int((await r.info("stats"))["total_commands_processed"])


async def reporter(r, st: Stats, stop: asyncio.Event) -> None:
    print(f"{'t, с':>5} {'секций':>8} {'секций/с':>9} {'SET NX/с':>9} {'занято, %':>10} {'ops/s Redis':>12}")
    t0 = time.perf_counter()
    prev_done = prev_attempts = prev_busy = 0
    while not stop.is_set():
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(stop.wait(), timeout=1)
        info = await r.info("stats")
        attempts = st.attempts - prev_attempts
        busy = 100 * (st.busy - prev_busy) / attempts if attempts else 0
        print(
            f"{time.perf_counter() - t0:>5.1f} {st.done:>8} {st.done - prev_done:>9} {attempts:>9}"
            f" {busy:>10.1f} {info['instantaneous_ops_per_sec']:>12}",
            flush=True,
        )
        prev_done, prev_attempts, prev_busy = st.done, st.attempts, st.busy


async def run_nolock(r, workers: int, iterations: int) -> dict:
    await r.delete(PLAIN)
    st = Stats()

    async def worker():
        for _ in range(iterations):
            value = int(await r.get(PLAIN) or 0)
            await r.set(PLAIN, value + 1)
            st.done += 1
            st.attempts += 1

    stop = asyncio.Event()
    rep = asyncio.create_task(reporter(r, st, stop))
    cmd0, t0 = await total_commands(r), time.perf_counter()
    await asyncio.gather(*(worker() for _ in range(workers)))
    elapsed = time.perf_counter() - t0
    stop.set()
    await rep
    final = int(await r.get(PLAIN) or 0)
    expected = workers * iterations
    return {
        "режим": "без блокировки (GET + SET)",
        "воркеров x итераций": f"{workers} x {iterations}",
        "ожидаемое значение": expected,
        "итоговое значение": final,
        "потеряно обновлений": f"{expected - final} ({100 * (expected - final) / expected:.1f} %)",
        "время, с": f"{elapsed:.2f}",
        "команд Redis": await total_commands(r) - cmd0,
        "ok": final < expected,
    }


async def run_lock(r, workers: int, iterations: int, ttl_ms: int) -> dict:
    await r.delete(LOCK, FENCE, STORE)
    lock = Lock(r, ttl_ms)
    st = Stats()

    async def worker(wid: int):
        for _ in range(iterations):
            owner = f"w{wid}-{uuid.uuid4().hex[:8]}"
            t0 = time.perf_counter()
            while True:
                st.attempts += 1
                token = await lock.try_acquire(owner)
                if token:
                    break
                st.busy += 1
                await asyncio.sleep(random.uniform(0.0005, 0.002))
            st.waits_ms.append((time.perf_counter() - t0) * 1000)
            value = int(await r.hget(STORE, "value") or 0)  # критическая секция:
            if not await lock.fenced_write(token, value + 1):  # read-modify-write
                st.rejected += 1
            if not await lock.release(owner):
                st.lost_lock += 1
            st.done += 1

    stop = asyncio.Event()
    rep = asyncio.create_task(reporter(r, st, stop))
    cmd0, t0 = await total_commands(r), time.perf_counter()
    await asyncio.gather(*(worker(i) for i in range(workers)))
    elapsed = time.perf_counter() - t0
    stop.set()
    await rep
    final = int(await r.hget(STORE, "value") or 0)
    expected = workers * iterations
    w = st.waits_ms
    return {
        "режим": f"блокировка SET NX PX {ttl_ms} + fencing",
        "воркеров x итераций": f"{workers} x {iterations}",
        "ожидаемое значение": expected,
        "итоговое значение": final,
        "потеряно обновлений": expected - final,
        "отклонено записей по токену": st.rejected,
        "лок истёк до освобождения": st.lost_lock,
        "попыток SET NX": st.attempts,
        "из них лок занят": f"{st.busy} ({100 * st.busy / st.attempts:.1f} %)",
        "последний fencing-токен": int(await r.get(FENCE) or 0),
        "ожидание лока p50 / p95 / p99 / max, мс": (
            f"{statistics.median(w):.1f} / {pct(w, 0.95):.1f} / {pct(w, 0.99):.1f} / {max(w):.1f}"
        ),
        "время, с": f"{elapsed:.2f}",
        "критических секций/с": f"{expected / elapsed:.0f}",
        "команд Redis": await total_commands(r) - cmd0,
        "ok": final == expected and st.rejected == 0 and st.lost_lock == 0,
    }


async def run_pause(r, ttl_ms: int, pause_ms: int) -> dict:
    await r.delete(LOCK, FENCE, STORE, NAIVE)
    lock = Lock(r, ttl_ms)
    t0 = time.perf_counter()
    res = {}

    def log(who: str, msg: str):
        print(f"{(time.perf_counter() - t0) * 1000:>6.0f} мс  {who}  {msg}", flush=True)

    async def client_a():
        token = await lock.try_acquire("A")
        log("A", f"взял лок, токен {token}, TTL {ttl_ms} мс")
        log("A", f"пауза {pause_ms} мс (как stop-the-world GC)")
        await asyncio.sleep(pause_ms / 1000)
        log("A", f"проснулся, лок сейчас у {await r.get(LOCK) or 'никого'}")
        await r.set(NAIVE, f"A (токен {token})")
        log("A", "без fencing: SET в обычный ключ прошёл, затёр запись B")
        res["a_write"] = await lock.fenced_write(token, f"A (токен {token})")
        log("A", f"с fencing: запись с токеном {token} {'принята' if res['a_write'] else 'ОТКЛОНЕНА'}")
        res["a_release"] = await lock.release("A")
        log("A", f"освобождение: {'снял лок' if res['a_release'] else 'лок уже не мой, не тронул'}")

    async def client_b():
        await asyncio.sleep(0.05)
        tries = 0
        while True:
            tries += 1
            # TTL с запасом: B держит лок, когда A просыпается
            token = await lock.try_acquire("B", ttl_ms=pause_ms * 4)
            if token:
                break
            await asyncio.sleep(0.01)
        log("B", f"взял лок после {tries} попыток (TTL A истёк), токен {token}")
        await r.set(NAIVE, f"B (токен {token})")
        res["b_write"] = await lock.fenced_write(token, f"B (токен {token})")
        log("B", f"записал с токеном {token}: {'принята' if res['b_write'] else 'отклонена'}")
        await asyncio.sleep(pause_ms / 1000)
        log("B", f"освобождение: {'снял лок' if await lock.release('B') else 'лок уже не мой'}")

    await asyncio.gather(client_a(), client_b())
    stored = await r.hget(STORE, "value")
    naive = await r.get(NAIVE)
    return {
        "режим": f"пауза владельца {pause_ms} мс при TTL {ttl_ms} мс",
        "обычный ключ (без fencing)": f"{naive}  <- устаревшая запись A затёрла B",
        "хранилище с fencing": f"{stored}  <- запись A отклонена",
        "ok": not res["a_write"] and res["b_write"] and not res["a_release"],
    }


def print_report(rep: dict, r_info: dict) -> None:
    print()
    width = max(len(k) for k in rep)
    for k, v in rep.items():
        if k != "ok":
            print(f"{k:<{width}}  {v}")
    for k, v in r_info.items():
        print(f"{k:<{width}}  {v}")
    print("OK" if rep["ok"] else "FAIL")


async def main_async(args) -> int:
    r = aioredis.from_url(args.url, decode_responses=True)
    try:
        if args.mode == "nolock":
            rep = await run_nolock(r, args.workers, args.iterations)
        elif args.mode == "lock":
            rep = await run_lock(r, args.workers, args.iterations, args.ttl_ms)
        else:
            rep = await run_pause(r, args.pause_ttl_ms, args.pause_ms)
        mem = await r.info("memory")
        persist = await r.info("persistence")
        cfg = await r.config_get("maxmemory-policy")
        r_info = {
            "Redis: память / maxmemory": f"{mem['used_memory_human']} / {mem['maxmemory_human']}",
            "Redis: maxmemory-policy": cfg["maxmemory-policy"],
            "Redis: AOF": f"aof_enabled={persist['aof_enabled']}, последняя запись "
            f"{persist['aof_last_write_status']}",
        }
        print_report(rep, r_info)
        return 0 if rep["ok"] else 1
    finally:
        await r.aclose()


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("mode", choices=["nolock", "lock", "pause"])
    p.add_argument("--url", default=os.environ.get("REDIS_URL", "redis://localhost:6379/0"))
    p.add_argument("--workers", type=int, default=50)
    p.add_argument("--iterations", type=int, default=200)
    p.add_argument("--ttl-ms", type=int, default=1000, help="TTL лока в режиме lock")
    p.add_argument("--pause-ttl-ms", type=int, default=500, help="TTL лока в режиме pause")
    p.add_argument("--pause-ms", type=int, default=1500, help="пауза владельца в режиме pause")
    return asyncio.run(main_async(p.parse_args(argv)))


if __name__ == "__main__":
    sys.exit(main())
