#!/usr/bin/env python3
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import closing
from dataclasses import dataclass
from http.client import HTTPConnection, HTTPException
import json
import math
from pathlib import Path
import random
import shlex
import subprocess
import sys
from tempfile import mkdtemp
from time import perf_counter, sleep
from urllib.parse import urlsplit


ROOT = Path(__file__).resolve().parents[1]
USER_IDS = tuple(f"load-{i:04d}" for i in range(1, 1001))
TOP_PATH = "/leaderboard/top?limit=10"
HTTP_ERRORS = (OSError, HTTPException, ValueError, RuntimeError)


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def compose(project, *args):
    result = subprocess.run(
        [str(ROOT / "scripts/compose.sh"), "-p", project, *args],
        text=True, capture_output=True, timeout=30,
    )
    require(result.returncode == 0, f"Compose {' '.join(args)} failed\n{result.stderr}")
    return result.stdout.strip()


def redis(project, *args, output="--raw"):
    return compose(project, "exec", "-T", "redis", "redis-cli", "-e", output, *args)


def redis_snapshot(project):
    return dict(
        line.split(":", 1)
        for line in redis(project, "INFO", "memory", "stats", "persistence").splitlines()
        if ":" in line
    )


def request_json(connection, method, path, score=None, expected=200):
    body = json.dumps({"score": score}) if score is not None else None
    headers = {"Content-Type": "application/json"} if body is not None else {}
    connection.request(method, path, body=body, headers=headers)
    with connection.getresponse() as response:
        payload = response.read()
        require(response.status == expected, f"HTTP {response.status}: {payload[:160]!r}")
    return json.loads(payload)


def check_top(top):
    require(isinstance(top, list), "Expected a JSON array from the leaderboard")
    for entry in top:
        require(isinstance(entry, dict) and isinstance(entry.get("user_id"), str)
                and type(entry.get("score")) in (int, float) and math.isfinite(entry["score"]),
                "Leaderboard entry must have a user_id and a finite score")
    scores = [entry["score"] for entry in top]
    require(scores == sorted(scores, reverse=True), "Leaderboard scores are out of order")
    require(len({entry["user_id"] for entry in top}) == len(top), "Duplicate leaderboard member")


def set_score(connection, user_id, score):
    actual = request_json(connection, "PUT", f"/leaderboard/{user_id}", score)
    require(actual == {"user_id": user_id, "score": score}, f"Unexpected response for {user_id}")


def wait_for_top(address, limit):
    deadline = perf_counter() + 30
    while True:
        try:
            with closing(HTTPConnection(*address, timeout=5)) as connection:
                top = request_json(connection, "GET", f"/leaderboard/top?limit={limit}")
            check_top(top)
            return top
        except HTTP_ERRORS:
            if perf_counter() >= deadline:
                raise
            sleep(0.25)


def write_report(reports, filename, lines):
    content = "\n".join(lines) + "\n"
    (reports / filename).write_text(content, encoding="utf-8")
    print(content, end="", flush=True)


def verify(project, address, reports):
    wait_for_top(address, 3)
    expected_config = {"appendonly": "yes", "maxmemory": "67108864", "maxmemory-policy": "noeviction"}
    config = redis(project, "CONFIG", "GET", *expected_config).splitlines()
    require(dict(zip(config[::2], config[1::2])) == expected_config, f"Unexpected Redis configuration: {config}")
    require(redis(project, "PING") == "PONG", "Redis did not reply PONG")
    existing = json.loads(redis(project, "ZRANGE", "leaderboard", "0", "-1", output="--json"))
    require(set(existing).issubset(USER_IDS), "Use a dedicated Compose project for the load-test leaderboard")

    alice, bob, carol = USER_IDS[:3]
    expected = [{"user_id": bob, "score": 1000030}, {"user_id": carol, "score": 1000020},
                {"user_id": alice, "score": 1000010}]
    with closing(HTTPConnection(*address, timeout=5)) as connection:
        for entry in expected:
            set_score(connection, entry["user_id"], entry["score"])
        actual = request_json(connection, "GET", "/leaderboard/top?limit=3")
        require(actual == expected, f"Unexpected initial top: {actual}")
        set_score(connection, alice, 1000040)
        updated = [{"user_id": alice, "score": 1000040}, *expected[:2]]
        actual = request_json(connection, "GET", "/leaderboard/top?limit=3")
        require(actual == updated, f"Unexpected top after score update: {actual}")
        bad_score = request_json(connection, "PUT", f"/leaderboard/{alice}", "bad", expected=400)
        bad_limit = request_json(connection, "GET", "/leaderboard/top?limit=0", expected=400)
        require(isinstance(bad_score, dict) and "score" in json.dumps(bad_score), "Missing score error message")
        require(isinstance(bad_limit, dict) and "limit" in json.dumps(bad_limit), "Missing limit error message")

    try:
        compose(project, "stop", "redis")
        with closing(HTTPConnection(*address, timeout=5)) as connection:
            for method, path, score in [("GET", TOP_PATH, None), ("PUT", f"/leaderboard/{alice}", 0)]:
                error = request_json(connection, method, path, score, expected=502)
                require(isinstance(error, dict) and "Redis command failed" in json.dumps(error),
                        f"Missing Redis error message for {method}")
    finally:
        compose(project, "start", "redis")

    require(wait_for_top(address, 3) == updated, "The leaderboard changed across the Redis restart")
    persistence = redis_snapshot(project)
    require(persistence["aof_enabled"] == "1" and persistence["aof_last_write_status"] == "ok"
            and int(persistence["aof_current_size"]) > 0, "AOF did not confirm a successful write")
    write_report(reports, "verification.txt", [
        "Redis PING: PONG | appendonly=yes | maxmemory=67108864 | maxmemory-policy=noeviction",
        "Initial top: " + json.dumps(expected),
        "After update: " + json.dumps(updated),
        "Invalid score and limit: HTTP 400",
        "GET and PUT while Redis was stopped: HTTP 502",
        "Redis stop/start: same top and scores | aof_enabled=1 | aof_last_write_status=ok",
    ])


@dataclass(frozen=True)
class OperationResult:
    method: str
    seconds: float
    error: str | None


def run_client(address, operations):
    results = []
    with closing(HTTPConnection(*address, timeout=5)) as connection:
        for user_id, score in operations:
            method = "GET" if user_id is None else "PUT"
            started = perf_counter()
            error = None
            try:
                if user_id is None:
                    top = request_json(connection, "GET", TOP_PATH)
                    check_top(top)
                    require(len(top) == 10, f"Expected 10 top entries, received {len(top)}")
                else:
                    set_score(connection, user_id, score)
            except HTTP_ERRORS as exc:
                error = f"{method} {exc}"
                connection.close()
            results.append(OperationResult(method, perf_counter() - started, error))
    return results


def load(args, address, reports):
    reads = args.requests * args.read_percent // 100
    writes = args.requests - reads
    rng = random.Random(42)
    operations = [(None, None)] * reads + [(rng.choice(USER_IDS), rng.randrange(100000)) for _ in range(writes)]
    rng.shuffle(operations)
    clients = min(args.clients, args.requests)

    with (reports / "01-load-start.txt").open("w", encoding="utf-8") as progress_log:
        def progress(message):
            print(message, flush=True)
            print(message, file=progress_log, flush=True)

        progress(shlex.join(["python3", *sys.argv]))
        progress(f"HTTP load: {args.requests} requests | {clients} concurrent clients")
        progress(f"Read/write ratio: {args.read_percent}/{100 - args.read_percent} | {reads} GET / {writes} PUT")
        with closing(HTTPConnection(*address, timeout=5)) as connection:
            for score, user_id in enumerate(USER_IDS):
                set_score(connection, user_id, score)
        require(int(redis(args.project, "ZCARD", "leaderboard")) == len(USER_IDS),
                "Expected exactly 1000 prepared participants")
        before = redis_snapshot(args.project)
        progress("Prepared 1000 participants before timing")
        progress("Starting measured requests")

        results = []
        started = perf_counter()
        with ThreadPoolExecutor(max_workers=clients) as workers:
            futures = [workers.submit(run_client, address, operations[i::clients]) for i in range(clients)]
            for future in as_completed(futures):
                results.extend(future.result())
                progress(f"{len(results):>6}/{args.requests} completed, {perf_counter() - started:.2f} s")
        elapsed = perf_counter() - started

    after = redis_snapshot(args.project)
    successes = Counter(result.method for result in results if result.error is None)
    attempts = Counter(result.method for result in results)
    errors = Counter(result.error for result in results if result.error is not None)
    latencies = sorted(result.seconds for result in results if result.error is None)
    p95 = f"{1000 * latencies[math.ceil(0.95 * len(latencies)) - 1]:.2f} ms" if latencies else "n/a"
    evicted_delta = int(after["evicted_keys"]) - int(before["evicted_keys"])
    write_report(reports, "02-load-results.txt", [
        "Redis leaderboard via userver | measured HTTP load",
        f"Requests attempted: {len(results)} | Duration: {elapsed:.3f} s",
        f"Successful GET reads:  {successes['GET']}/{attempts['GET']}",
        f"Successful PUT writes: {successes['PUT']}/{attempts['PUT']}",
        f"Errors: {sum(errors.values())}",
        *[f"  {count} × {reason}" for reason, count in errors.most_common()],
        f"Throughput: {len(results) / elapsed:.2f} requests/s | Successful request p95: {p95}",
        f"{'Redis metric':<20} {'Before':>12} {'After':>12}",
        *[f"{name:<20} {before[name]:>12} {after[name]:>12}" for name in ("used_memory", "maxmemory", "evicted_keys")],
        f"evicted_keys delta: {evicted_delta}",
    ])

    with closing(HTTPConnection(*address, timeout=5)) as connection:
        top = request_json(connection, "GET", TOP_PATH)
    check_top(top)
    member_count = int(redis(args.project, "ZCARD", "leaderboard"))
    require(len(top) == 10 and member_count == len(USER_IDS), "Unexpected leaderboard size after load")
    write_report(reports, "03-leaderboard.txt", [
        f"GET {TOP_PATH} | sorted by descending score",
        f"{'Rank':>4}  {'User':<12} {'Score':>9}",
        *[f"{rank:>4}  {entry['user_id']:<12} {entry['score']:>9g}" for rank, entry in enumerate(top, 1)],
        f"Total participants (ZCARD): {member_count}",
        f"used_memory: {after['used_memory']} bytes | maxmemory: {after['maxmemory']} bytes",
        f"evicted_keys: {after['evicted_keys']} | aof_enabled: {after['aof_enabled']} | "
        f"aof_last_write_status: {after['aof_last_write_status']}",
    ])
    return 1 if errors else 0


def main():
    parser = argparse.ArgumentParser(description="Verify Redis persistence and load the userver leaderboard")
    parser.add_argument("project", help="Dedicated Compose project with Redis and userver already running")
    parser.add_argument("--url", default="http://127.0.0.1:8080", help="Base HTTP URL of userver")
    parser.add_argument("--requests", type=int, default=10000, help="Number of measured requests")
    parser.add_argument("--clients", type=int, default=8, help="Number of concurrent HTTP clients")
    parser.add_argument("--read-percent", type=int, default=80, help="Percentage of GET requests")
    args = parser.parse_args()
    url = urlsplit(args.url)
    if url.scheme != "http" or not url.hostname or url.username or url.path not in ("", "/") or url.query or url.fragment:
        parser.error("--url must be a base HTTP URL without credentials or a path")
    if args.requests <= 0 or args.clients <= 0 or not 0 <= args.read_percent <= 100:
        parser.error("requests and clients must be positive, and read-percent must be between 0 and 100")
    address = (url.hostname, url.port or 80)

    log_root = ROOT / "logs/redis"
    log_root.mkdir(parents=True, exist_ok=True)
    reports = Path(mkdtemp(prefix="run.", dir=log_root))
    print(f"Reports: {reports}", flush=True)
    try:
        verify(args.project, address, reports)
        return load(args, address, reports)
    except (*HTTP_ERRORS, subprocess.TimeoutExpired) as error:
        print(error, file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
