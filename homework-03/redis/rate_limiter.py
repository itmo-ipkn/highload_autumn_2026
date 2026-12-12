import json
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import redis

REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
REDIS_PASSWORD = os.getenv("REDIS_PASSWORD") or None
TOTAL_REQUESTS = int(os.getenv("TOTAL_REQUESTS", "5000"))
WORKERS = int(os.getenv("WORKERS", "32"))
USER_COUNT = int(os.getenv("USER_COUNT", "8"))
LIMIT = int(os.getenv("LIMIT", "100"))
WINDOW_SECONDS = int(os.getenv("WINDOW_SECONDS", "300"))
ARTIFACTS_DIR = Path(os.getenv("ARTIFACTS_DIR", "/artifacts"))

thread_state = threading.local()


def get_client():
    if not hasattr(thread_state, "client"):
        thread_state.client = redis.Redis(
            host=REDIS_HOST,
            port=REDIS_PORT,
            password=REDIS_PASSWORD,
            decode_responses=True,
        )
    return thread_state.client


def main():
    run_id = os.getenv("RUN_ID", str(time.time_ns()))
    window_id = int(time.time()) // WINDOW_SECONDS
    keys = {
        user_id: f"rate_limit:{run_id}:{window_id}:{user_id}"
        for user_id in range(USER_COUNT)
    }

    def attempt(index):
        user_id = index % USER_COUNT
        client = get_client()
        current = client.incr(keys[user_id])
        if current == 1:
            if not client.expire(keys[user_id], WINDOW_SECONDS, nx=True):
                raise RuntimeError(f"Failed to set TTL for {keys[user_id]}")
        return user_id, current <= LIMIT

    started_at = time.perf_counter()
    with ThreadPoolExecutor(max_workers=WORKERS) as executor:
        results = list(executor.map(attempt, range(TOTAL_REQUESTS)))
    elapsed = time.perf_counter() - started_at

    users = {
        user_id: {
            "key": keys[user_id],
            "requests": 0,
            "allowed": 0,
            "rejected": 0,
        }
        for user_id in range(USER_COUNT)
    }
    for user_id, allowed in results:
        users[user_id]["requests"] += 1
        if allowed:
            users[user_id]["allowed"] += 1
        else:
            users[user_id]["rejected"] += 1

    control_client = redis.Redis(
        host=REDIS_HOST,
        port=REDIS_PORT,
        password=REDIS_PASSWORD,
        decode_responses=True,
    )
    for stats in users.values():
        stats["stored_count"] = int(control_client.get(stats["key"]))
        stats["ttl_ms"] = control_client.pttl(stats["key"])
        assert stats["allowed"] == min(stats["requests"], LIMIT)
        assert stats["rejected"] == max(stats["requests"] - LIMIT, 0)
        assert stats["stored_count"] == stats["requests"]
        assert 0 < stats["ttl_ms"] <= WINDOW_SECONDS * 1000

    allowed_total = sum(stats["allowed"] for stats in users.values())
    rejected_total = sum(stats["rejected"] for stats in users.values())
    assert allowed_total + rejected_total == TOTAL_REQUESTS

    summary = {
        "run_id": run_id,
        "window_id": window_id,
        "window_seconds": WINDOW_SECONDS,
        "limit_per_user": LIMIT,
        "workers": WORKERS,
        "total_requests": TOTAL_REQUESTS,
        "allowed": allowed_total,
        "rejected": rejected_total,
        "elapsed_seconds": round(elapsed, 3),
        "requests_per_second": round(TOTAL_REQUESTS / elapsed, 2),
        "users": list(users.values()),
        "status": "PASS",
    }

    lines = [
        "Redis fixed-window rate limiter: PASS",
        f"run_id={run_id} window_id={window_id} window={WINDOW_SECONDS}s",
        f"workers={WORKERS} users={USER_COUNT} limit={LIMIT} requests={TOTAL_REQUESTS}",
        f"allowed={allowed_total} rejected={rejected_total}",
        f"elapsed={elapsed:.3f}s throughput={TOTAL_REQUESTS / elapsed:.2f} requests/s",
        "user  requests  allowed  rejected  stored_count  ttl_ms",
    ]
    lines.extend(
        f"{user_id:>4}  {stats['requests']:>8}  {stats['allowed']:>7}  "
        f"{stats['rejected']:>8}  {stats['stored_count']:>12}  {stats['ttl_ms']:>7}"
        for user_id, stats in users.items()
    )
    output = "\n".join(lines) + "\n"

    ARTIFACTS_DIR.mkdir(parents=True, exist_ok=True)
    (ARTIFACTS_DIR / "rate-limit-load.txt").write_text(output, encoding="utf-8")
    (ARTIFACTS_DIR / "rate-limit-load.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    print(output, end="")


if __name__ == "__main__":
    main()
