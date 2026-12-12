#!/usr/bin/env python3

import argparse
import random
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

# The project is a uv project without an installed package: pytest adds `src` to
# the path through `pythonpath`, but running this file directly does not, so the
# script adds it itself (README usage: `uv run python src/lab03/ratelimit.py`).
SRC = Path(__file__).resolve().parents[1]
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from lab03.redis_client import RedisClient, RedisError

DEFAULT_LIMIT = 10
DEFAULT_WINDOW_SECONDS = 60
DEFAULT_PREFIX = "ratelimit"
WINDOWS = 2


class Redis(Protocol):

    def command(self, *args: Any) -> Any: ...


@dataclass(frozen=True)
class LimiterConfig:
    limit: int = DEFAULT_LIMIT
    window_seconds: int = DEFAULT_WINDOW_SECONDS
    prefix: str = DEFAULT_PREFIX


class RateLimiter:

    def __init__(self, client: Redis, config: LimiterConfig | None = None) -> None:
        self.client = client
        self.config = config or LimiterConfig()

    def key(self, client_id: str, now: float) -> str:
        window = int(now // self.config.window_seconds)
        return f"{self.config.prefix}:{client_id}:{window}"

    def allow(self, client_id: str, now: float | None = None) -> tuple[bool, int]:
        timestamp = time.time() if now is None else now
        key = self.key(client_id, timestamp)
        counter = self.client.command("INCR", key)
        if counter == 1:
            # New window: arm the TTL so it expires by itself (P3-3).
            self.client.command("EXPIRE", key, self.config.window_seconds)
        return counter <= self.config.limit, counter


@dataclass(frozen=True)
class LoadTestResult:
    requests: int
    clients: int
    windows: int
    allowed: int
    rejected: int
    expected_allowed: int
    keys: int
    keys_with_ttl: int
    elapsed_seconds: float

    def summary(self) -> str:
        share = (
            f"{self.allowed / self.requests * 100:.2f} %" if self.requests else "0 %"
        )
        return (
            f"requests={self.requests} clients={self.clients} windows={self.windows} "
            f"allowed={self.allowed} rejected={self.rejected} ({share} allowed) "
            f"expected_allowed={self.expected_allowed} "
            f"keys={self.keys} keys_with_ttl={self.keys_with_ttl} "
            f"elapsed={self.elapsed_seconds:.2f}s"
        )


def run_load_test(
    client: Redis,
    config: LimiterConfig,
    clients: int,
    requests: int,
    seed: int = 42,
) -> LoadTestResult:
    limiter = RateLimiter(client, config)
    rng = random.Random(seed)
    hits: dict[tuple[str, int], int] = {}
    allowed = rejected = 0
    started = time.time()

    for _ in range(requests):
        client_id = f"client-{rng.randint(1, clients)}"
        window = rng.randint(0, WINDOWS - 1)
        hits[(client_id, window)] = hits.get((client_id, window), 0) + 1
        ok, _ = limiter.allow(client_id, window * config.window_seconds)
        if ok:
            allowed += 1
        else:
            rejected += 1

    expected_allowed = sum(min(n, config.limit) for n in hits.values())

    keys = int(client.command("DBSIZE"))
    keys_with_ttl = sum(
        1
        for key in client.command("KEYS", f"{config.prefix}:*")
        if int(client.command("TTL", key)) > 0
    )

    return LoadTestResult(
        requests=requests,
        clients=clients,
        windows=WINDOWS,
        allowed=allowed,
        rejected=rejected,
        expected_allowed=expected_allowed,
        keys=keys,
        keys_with_ttl=keys_with_ttl,
        elapsed_seconds=time.time() - started,
    )


def read_evicted(client: Redis) -> int:
    for line in client.command("INFO", "stats").splitlines():
        if line.startswith("evicted_keys:"):
            return int(line.split(":", 1)[1])
    return 0


def run_eviction_demo(client: Redis, cap: int = 40000) -> dict[str, int]:
    before = read_evicted(client)
    started = time.time()
    ops = 0
    for index in range(cap):
        client.command("SETEX", f"fill:{index}", 3600, "x")
        ops += 1
        # Checking INFO every 1000 ops is enough to see the policy engage.
        if ops % 1000 == 0 and read_evicted(client) > before:
            break

    return {
        "ops": ops,
        "evicted_before": before,
        "evicted_after": read_evicted(client),
        "elapsed_seconds": round(time.time() - started, 2),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Part 3 rate limiter load test (P3-3, P3-4)"
    )
    parser.add_argument("--host", default="localhost")
    parser.add_argument("--port", type=int, default=6379)
    parser.add_argument(
        "--requests", type=int, default=6000, help=">= several thousand (P3-4)"
    )
    parser.add_argument("--clients", type=int, default=200)
    parser.add_argument("--limit", type=int, default=DEFAULT_LIMIT)
    parser.add_argument("--window", type=int, default=DEFAULT_WINDOW_SECONDS)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument(
        "--evict-demo",
        type=int,
        default=0,
        help="also fill memory with volatile keys up to this many SETEX ops "
        "(~40k keys are needed to pass the 4 MB maxmemory)",
    )
    parser.add_argument("--flush", action="store_true", help="FLUSHDB before the test")
    args = parser.parse_args(argv)

    config = LimiterConfig(limit=args.limit, window_seconds=args.window)
    with RedisClient(args.host, args.port) as client:
        if args.flush:
            client.command("FLUSHDB")

        print(
            f"[p3] limiter: limit={config.limit} window={config.window_seconds}s "
            f"prefix={config.prefix}"
        )
        print(
            f"[p3] server: maxmemory={client.command('CONFIG', 'GET', 'maxmemory')} "
            f"policy={client.command('CONFIG', 'GET', 'maxmemory-policy')}"
        )

        result = run_load_test(client, config, args.clients, args.requests, args.seed)
        print(f"[p3] load test: {result.summary()}")
        print(f"[p3] matches expectation: {result.allowed == result.expected_allowed}")
        print(f"[p3] all window keys have a TTL: {result.keys_with_ttl == result.keys}")

        if args.evict_demo:
            demo = run_eviction_demo(client, args.evict_demo)
            print(
                f"[p3] eviction demo: ops={demo['ops']} evicted "
                f"{demo['evicted_before']} -> {demo['evicted_after']} "
                f"({demo['elapsed_seconds']}s)"
            )

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
