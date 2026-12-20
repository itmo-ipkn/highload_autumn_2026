import asyncio
import os
import random
import signal
import time
from collections import Counter, deque
from contextlib import AsyncExitStack

import httpx

OPERATIONS = ["create", "read", "update"] * 8 + ["missing"]
TICK_INTERVAL = 0.1


def operation_for(request_index: int, instance_count: int) -> str:
    return OPERATIONS[(request_index // instance_count) % len(OPERATIONS)]


async def send_request(
    client: httpx.AsyncClient,
    operation: str,
    item_ids: deque[str],
    statuses: Counter,
) -> None:
    try:
        if operation == "create" or operation != "missing" and not item_ids:
            response = await client.post("/items", json={"name": "load-test"})
            if response.status_code == 201:
                item_ids.append(response.json()["id"])
        elif operation == "missing":
            response = await client.get("/items/load-test-missing")
        elif operation == "read":
            response = await client.get(f"/items/{random.choice(item_ids)}")
        else:
            response = await client.put(
                f"/items/{random.choice(item_ids)}",
                json={"name": "updated-by-load-test"},
            )
        statuses[str(response.status_code)] += 1
    except httpx.HTTPError:
        statuses["request_error"] += 1


async def run() -> None:
    app_urls = [url.strip().rstrip("/") for url in os.getenv(
        "APP_URLS",
        "http://app-a:8000,http://app-b:8000",
    ).split(",") if url.strip()]
    target_rps = float(os.getenv("TARGET_RPS", "30"))
    ramp_seconds = float(os.getenv("RAMP_SECONDS", "120"))
    if not app_urls or target_rps <= 0 or ramp_seconds <= 0:
        raise ValueError("APP_URLS, TARGET_RPS, and RAMP_SECONDS must be positive")

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)

    statuses: Counter = Counter()
    request_index = 0
    rate_credit = 0.0
    started_at = time.monotonic()
    next_report = started_at + 10

    async with AsyncExitStack() as stack:
        clients = [
            await stack.enter_async_context(
                httpx.AsyncClient(
                    base_url=url,
                    headers={"X-Load-Test": "true"},
                    timeout=5,
                )
            )
            for url in app_urls
        ]
        item_ids = [deque(maxlen=1000) for _ in app_urls]
        print(f"Ramping to {target_rps:g} RPS over {ramp_seconds:g} seconds", flush=True)

        while not stop.is_set():
            tick_started = time.monotonic()
            elapsed = tick_started - started_at
            current_rps = max(1.0, target_rps * min(elapsed / ramp_seconds, 1.0))
            rate_credit += current_rps * TICK_INTERVAL
            request_count = int(rate_credit)
            rate_credit -= request_count

            requests = []
            for _ in range(request_count):
                instance_index = request_index % len(clients)
                requests.append(
                    send_request(
                        clients[instance_index],
                        operation_for(request_index, len(clients)),
                        item_ids[instance_index],
                        statuses,
                    )
                )
                request_index += 1
            if requests:
                await asyncio.gather(*requests)

            if tick_started >= next_report:
                print(
                    f"target={current_rps:.1f} RPS, requests={request_index}, statuses={dict(statuses)}",
                    flush=True,
                )
                next_report += 10

            wait_time = max(0, TICK_INTERVAL - (time.monotonic() - tick_started))
            try:
                await asyncio.wait_for(stop.wait(), timeout=wait_time)
            except TimeoutError:
                pass

    print(f"Load stopped after {request_index} requests; statuses={dict(statuses)}", flush=True)


if __name__ == "__main__":
    asyncio.run(run())
