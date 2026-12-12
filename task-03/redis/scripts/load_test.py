from __future__ import annotations

import asyncio
import os
import sys
import time
from collections import Counter

import aiohttp

BASE_URL = os.getenv("BASE_URL")
PATH = os.getenv("LOAD_TEST_PATH", "/limited")
CLIENT_ID = os.getenv("CLIENT_ID")
TOTAL = int(os.getenv("TOTAL"))
CONCURRENCY = int(os.getenv("CONCURRENCY"))
EXPECTED_LIMIT = int(os.getenv("RATE_LIMIT_MAX"))
TOLERANCE = int(os.getenv("LIMIT_TOLERANCE", "5"))


async def one_request(
    session: aiohttp.ClientSession,
    sem: asyncio.Semaphore,
    url: str,
    client_id: str,
) -> int:
    headers = {"X-Client-Id": client_id}
    async with sem:
        try:
            async with session.get(url, headers=headers) as resp:
                await resp.read()
                return resp.status
        except aiohttp.ClientError:
            return 0


async def run() -> int:
    url = f"{BASE_URL}{PATH}"
    sem = asyncio.Semaphore(CONCURRENCY)
    timeout = aiohttp.ClientTimeout(total=30)

    print(
        f"Target: {url}\n"
        f"Client-Id: {CLIENT_ID!r}  total={TOTAL}  concurrency={CONCURRENCY}\n"
        f"Expected limit (approx): {EXPECTED_LIMIT} OK, rest 429\n"
    )

    started = time.perf_counter()
    async with aiohttp.ClientSession(timeout=timeout) as session:
        tasks = [
            one_request(session, sem, url, CLIENT_ID) for _ in range(TOTAL)
        ]
        statuses = await asyncio.gather(*tasks)
    elapsed = time.perf_counter() - started

    counts = Counter(statuses)
    ok = counts.get(200, 0)
    limited = counts.get(429, 0)
    other = TOTAL - ok - limited
    rps = TOTAL / elapsed if elapsed > 0 else 0.0

    print("Results")
    print(f"  elapsed:   {elapsed:.2f}s")
    print(f"  RPS:       {rps:.0f}")
    print(f"  HTTP 200:  {ok}")
    print(f"  HTTP 429:  {limited}")
    if other:
        print(f"  other:     {dict((k, v) for k, v in counts.items() if k not in (200, 429))}")
        print(f"  failures:  {counts.get(0, 0)} (network/timeout -> status 0)")

    exit_code = 0
    if ok < EXPECTED_LIMIT - TOLERANCE or ok > EXPECTED_LIMIT + TOLERANCE:
        print(
            f"\nWARN: got {ok} successes; expected ~{EXPECTED_LIMIT}."
        )
        exit_code = 1

    if limited == 0 and TOTAL > EXPECTED_LIMIT:
        print("\nFAIL: no 429 responses despite TOTAL > limit.")
        exit_code = 1

    if counts.get(0, 0) > 0:
        print("\nFAIL: some requests did not complete.")
        exit_code = 1

    if exit_code == 0:
        print("\nPASS: rate limiter behaved as expected for one client bucket.")

    return exit_code


def main() -> None:
    try:
        code = asyncio.run(run())
    except KeyboardInterrupt:
        print("\nInterrupted.", file=sys.stderr)
        code = 130
    raise SystemExit(code)


if __name__ == "__main__":
    main()
