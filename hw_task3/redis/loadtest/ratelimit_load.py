"""Load test for a fixed-window rate limiter built on Redis INCR + EXPIRE.

    python ratelimit_load.py run      # generate load, print live stats and a report
    python ratelimit_load.py verify   # check across all runs/replicas: allowed per window <= LIMIT

Limiter (one round trip, atomic):
    MULTI
      INCR   rl:{client}:{window}          -> n
      EXPIRE rl:{client}:{window} W NX     (TTL is set once, on the first request in the window)
    EXEC
    allowed = n <= LIMIT

Two kinds of simulated API clients share the same Redis:
  * normal clients send ~NORMAL_RPS requests per second (Poisson), below the limit;
  * bots keep BOT_CONCURRENCY requests in flight all the time.
Several replicas of this script can run at once (docker compose up --scale loadgen=3): the
client names are the same, so replicas compete for the same counters - the limit is global.
"""
import asyncio
import os
import random
import socket
import sys
import time
from collections import defaultdict

import redis.asyncio as aioredis

REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379/0")
LIMIT = int(os.environ.get("LIMIT", "20"))
WINDOW = int(os.environ.get("WINDOW_SEC", "1"))
DURATION = float(os.environ.get("DURATION_SEC", "20"))
NORMAL_CLIENTS = int(os.environ.get("NORMAL_CLIENTS", "45"))
NORMAL_RPS = float(os.environ.get("NORMAL_RPS", "10"))
BOT_CLIENTS = int(os.environ.get("BOT_CLIENTS", "5"))
BOT_CONCURRENCY = int(os.environ.get("BOT_CONCURRENCY", "10"))
POOL = int(os.environ.get("POOL_SIZE", "128"))
AUDIT_KEY = "audit:allowed"  # hash "client:window" -> allowed count, no TTL (never evicted)

G, R, Y, B, DIM, RST = "\033[32m", "\033[31m", "\033[33m", "\033[1m", "\033[2m", "\033[0m"
if os.environ.get("NO_COLOR") or not sys.stdout.isatty():
    G = R = Y = B = DIM = RST = ""


class Stats:
    def __init__(self):
        self.req = defaultdict(int)
        self.ok = defaultdict(int)
        self.allowed_in_window = defaultdict(int)  # (client, window) -> allowed
        self.lat = []
        self.errors = 0
        self.sec_req = self.sec_ok = 0
        self.sec_lat = []


async def check(r: aioredis.Redis, client: str, st: Stats) -> None:
    window = int(time.time()) // WINDOW
    key = f"rl:{client}:{window}"
    t0 = time.perf_counter()
    try:
        async with r.pipeline(transaction=True) as p:
            p.execute_command("INCR", key)  # redis-py p.incr() would send INCRBY key 1
            p.expire(key, WINDOW + 1, nx=True)
            n, _ = await p.execute()
    except Exception as e:
        st.errors += 1
        if st.errors <= 3:
            print(f"{R}error: {e!r}{RST}", flush=True)
        await asyncio.sleep(0.01)
        return
    dt = (time.perf_counter() - t0) * 1000
    st.lat.append(dt)
    st.sec_lat.append(dt)
    st.req[client] += 1
    st.sec_req += 1
    if n <= LIMIT:
        st.ok[client] += 1
        st.sec_ok += 1
        st.allowed_in_window[(client, window)] += 1


async def normal_client(r, name, st, stop_at):
    rnd = random.Random(name)
    while time.time() < stop_at:
        await asyncio.sleep(rnd.expovariate(NORMAL_RPS))
        asyncio.ensure_future(check(r, name, st))


async def bot_worker(r, name, st, stop_at):
    while time.time() < stop_at:
        await check(r, name, st)


def pct(values, p):
    if not values:
        return 0.0
    s = sorted(values)
    return s[min(len(s) - 1, int(len(s) * p))]


async def ticker(st, t_start, stop_at, r):
    while time.time() < stop_at:
        await asyncio.sleep(1)
        info = await r.info("stats")
        keys = await r.dbsize()
        print(f"  t={time.time() - t_start:5.1f}s  checks/s={st.sec_req:6d}  "
              f"{G}allowed/s={st.sec_ok:5d}{RST}  {R}rejected/s={st.sec_req - st.sec_ok:6d}{RST}  "
              f"p99={pct(st.sec_lat, 0.99):5.2f}ms  redis ops/s={info['instantaneous_ops_per_sec']:6d}  "
              f"keys={keys}", flush=True)
        st.sec_req = st.sec_ok = 0
        st.sec_lat = []


async def run() -> None:
    # blocking pool: when all connections are busy a check waits for one instead of failing
    pool = aioredis.BlockingConnectionPool.from_url(REDIS_URL, max_connections=POOL, timeout=10,
                                                    decode_responses=True)
    r = aioredis.Redis(connection_pool=pool)
    await r.ping()
    normals = [f"api-key-{i:02d}" for i in range(1, NORMAL_CLIENTS + 1)]
    bots = [f"bot-{i:02d}" for i in range(1, BOT_CLIENTS + 1)]
    st = Stats()
    host = socket.gethostname()
    print(f"{B}rate limiter load test{RST} on {host}: fixed window {LIMIT} req / {WINDOW}s, "
          f"{NORMAL_CLIENTS} normal clients x ~{NORMAL_RPS:g} rps + {BOT_CLIENTS} bots x "
          f"{BOT_CONCURRENCY} in-flight, {DURATION:g}s", flush=True)

    t_start = time.time()
    stop_at = t_start + DURATION
    tasks = [normal_client(r, n, st, stop_at) for n in normals]
    tasks += [bot_worker(r, b, st, stop_at) for b in bots for _ in range(BOT_CONCURRENCY)]
    tasks.append(ticker(st, t_start, stop_at, r))
    await asyncio.gather(*tasks)
    await asyncio.sleep(0.2)  # let in-flight checks of normal clients finish
    elapsed = time.time() - t_start

    # write per-window allowed counts for the cross-replica verification
    async with r.pipeline(transaction=False) as p:
        for (client, window), cnt in st.allowed_in_window.items():
            p.hincrby(AUDIT_KEY, f"{client}:{window}", cnt)
        await p.execute()

    total = sum(st.req.values())
    allowed = sum(st.ok.values())
    print()
    print(f"{B}==== result ({host}) ===={RST}")
    print(f"checks: {total:,} in {elapsed:.1f}s -> {total / elapsed:,.0f} checks/s "
          f"({2 * total:,} Redis commands INCR+EXPIRE), errors: {st.errors}")
    print(f"{G}allowed : {allowed:>9,} ({100 * allowed / max(total, 1):5.1f}%){RST}")
    print(f"{R}rejected: {total - allowed:>9,} ({100 * (total - allowed) / max(total, 1):5.1f}%){RST}")
    print(f"latency of one check: p50={pct(st.lat, .5):.2f}ms  p95={pct(st.lat, .95):.2f}ms  "
          f"p99={pct(st.lat, .99):.2f}ms  max={max(st.lat, default=0):.2f}ms")
    print()
    print(f"{B}{'group':<8}{'clients':>8}{'requests':>11}{'allowed':>10}{'rejected':>11}"
          f"{'allowed/s per client':>23}{RST}")
    for label, group in (("normal", normals), ("bots", bots)):
        rq = sum(st.req[c] for c in group)
        ok = sum(st.ok[c] for c in group)
        print(f"{label:<8}{len(group):>8}{rq:>11,}{G}{ok:>10,}{RST}{R}{rq - ok:>11,}{RST}"
              f"{ok / max(len(group), 1) / elapsed:>23.1f}")
    print()
    print(f"{B}{'client':<12}{'requests':>10}{'allowed':>9}{'rejected':>10}  max allowed in one window{RST}")
    max_win = defaultdict(int)
    for (c, _w), cnt in st.allowed_in_window.items():
        max_win[c] = max(max_win[c], cnt)
    for c in bots + normals[:5]:
        mark = f"{G}<= {LIMIT} OK{RST}" if max_win[c] <= LIMIT else f"{R}> {LIMIT} !!{RST}"
        print(f"{c:<12}{st.req[c]:>10,}{st.ok[c]:>9,}{st.req[c] - st.ok[c]:>10,}  {max_win[c]:>3} {mark}")
    if len(normals) > 5:
        print(f"{DIM}... {len(normals) - 5} more normal clients{RST}")
    await r.aclose()


async def verify() -> None:
    r = aioredis.from_url(REDIS_URL, decode_responses=True)
    data = await r.hgetall(AUDIT_KEY)
    per_client = defaultdict(list)
    for field, cnt in data.items():
        client, window = field.rsplit(":", 1)
        per_client[client].append((int(window), int(cnt)))
    bad = [(c, w, n) for c, ws in per_client.items() for w, n in ws if n > LIMIT]
    windows = len(data)
    print(f"{B}verify{RST}: {windows:,} (client, window) pairs from all runs/replicas, limit {LIMIT}/window")
    for c in sorted(per_client)[:3] + sorted(per_client)[-3:]:
        ws = per_client[c]
        print(f"  {c:<12} windows={len(ws):4d}  allowed total={sum(n for _, n in ws):6,}  "
              f"max per window={max(n for _, n in ws):3d}")
    if bad:
        print(f"{R}VIOLATIONS: {len(bad)}{RST}", bad[:10])
        sys.exit(1)
    print(f"{G}OK: no window has more than {LIMIT} allowed requests{RST}")
    await r.aclose()


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "run"
    asyncio.run(verify() if cmd == "verify" else run())
