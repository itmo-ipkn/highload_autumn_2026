import concurrent.futures
import json
import math
import time
from pathlib import Path

import redis


WORKERS = 8
UPDATES_PER_WORKER = 5000
PLAYERS_PER_WORKER = 1000
KEY = "hw3:leaderboard"


def client():
    return redis.Redis(host="redis", decode_responses=True, socket_timeout=5)


def percentile(values, fraction):
    return sorted(values)[max(0, math.ceil(len(values) * fraction) - 1)]


def run_worker(worker):
    connection = client()
    latencies = []
    expected = {}
    reads = 0
    started = time.perf_counter()
    for update in range(UPDATES_PER_WORKER):
        player = f"player:{worker:02d}:{update % PLAYERS_PER_WORKER:04d}"
        score = update * WORKERS + worker
        before = time.perf_counter()
        connection.zadd(KEY, {player: score})
        latencies.append((time.perf_counter() - before) * 1000)
        expected[player] = float(score)
        if update % 10 == 0:
            before = time.perf_counter()
            top = connection.zrevrange(KEY, 0, 9, withscores=True)
            latencies.append((time.perf_counter() - before) * 1000)
            assert top == sorted(top, key=lambda item: (item[1], item[0]), reverse=True)
            reads += 1
    connection.close()
    return {
        "worker": worker,
        "updates": UPDATES_PER_WORKER,
        "reads": reads,
        "elapsed_seconds": round(time.perf_counter() - started, 3),
        "p99_ms": round(percentile(latencies, 0.99), 3),
    }, latencies, expected


def main():
    connection = client()
    settings = connection.config_get("append*", "maxmemory*")
    assert settings["appendonly"] == "yes" and settings["appendfsync"] == "everysec"
    assert settings["maxmemory"] == "134217728" and settings["maxmemory-policy"] == "noeviction"
    # This dedicated key belongs to the repeatable experiment, not shared data.
    connection.delete(KEY)
    started = time.perf_counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=WORKERS) as pool:
        results = list(pool.map(run_worker, range(WORKERS)))
    elapsed = time.perf_counter() - started

    expected = {key: value for _, _, players in results for key, value in players.items()}
    expected_ranking = sorted(expected.items(), key=lambda item: (item[1], item[0]), reverse=True)
    actual = connection.zrevrange(KEY, 0, -1, withscores=True)
    assert actual == expected_ranking, "Leaderboard differs from independent expected state"
    latencies = [value for _, times, _ in results for value in times]
    operations = sum(row["updates"] + row["reads"] for row, _, _ in results)
    report = {
        "scenario": "ZADD + ZREVRANGE, 8 concurrent clients, no pipeline",
        "workers": [row for row, _, _ in results],
        "operations": operations,
        "errors": 0,
        "seconds": round(elapsed, 3),
        "operations_per_second": round(operations / elapsed, 2),
        "p50_ms": round(percentile(latencies, 0.50), 3),
        "p95_ms": round(percentile(latencies, 0.95), 3),
        "p99_ms": round(percentile(latencies, 0.99), 3),
        "players": len(actual),
        "all_scores_verified": True,
        "top10": actual[:10],
        "config": settings,
        "memory": connection.info("memory"),
        "persistence": connection.info("persistence"),
        "evicted_keys": connection.info("stats")["evicted_keys"],
    }
    destination = Path("/evidence/redis-load.json")
    temporary = destination.with_suffix(".tmp")
    temporary.write_text(json.dumps(report, indent=2) + "\n")
    temporary.replace(destination)
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
