import argparse
import base64
import hashlib
import json
import math
import re
import secrets
import shlex
import subprocess
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
ARTIFACTS = ROOT / "artifacts"
COMPOSE = ["docker", "compose"]
CLIENT = COMPOSE + ["exec", "-T", "--user", "hadoop", "client"]


def command(args, filename=None, data=None, allowed=(0,), timeout=900):
    result = subprocess.run(
        args, cwd=ROOT, input=data, text=True, stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT, timeout=timeout,
    )

    if filename:
        stamp = datetime.now(timezone.utc).isoformat()
        (ARTIFACTS / filename).write_text(
            f"UTC {stamp}\n$ {shlex.join(args)}\n\n" + result.stdout
        )

    if result.returncode not in allowed:
        raise RuntimeError(f"Command failed ({result.returncode}): {shlex.join(args)}\n{result.stdout[-5000:]}")

    return result


def client(*args, **kwargs):
    return command(CLIENT + list(args), **kwargs)


def fsck(filename):
    return client(
        "hdfs", "fsck", "/events/events.csv", "-files", "-blocks", "-locations",
        filename=filename,
    ).stdout


def manifest():
    data = json.loads(client("cat", "/data/manifest.json").stdout)
    (ARTIFACTS / "manifest.json").write_text(json.dumps(data, indent=2) + "\n")

    return data


def parse_job(mode, expected):
    result = client("bash", "/work/hadoop/job.sh", mode, filename=f"hadoop-{mode}.log")
    totals = {}

    for kind, count, cents in re.findall(
        r"^(view|click|add_to_cart|purchase|refund)\t(\d+)\t(-?\d+)$", result.stdout, re.M
    ):
        totals[kind] = {"count": int(count), "cents": int(cents)}

    counters = {}

    for name in ("Map input records", "Map output records", "Reduce input records",
                 "Combine input records", "Combine output records", "BadRows"):
        found = re.findall(r"^\s*" + re.escape(name) + r"=(\d+)\s*$", result.stdout, re.M)
        counters[name] = int(found[-1]) if found else 0

    if totals != expected["totals"] or counters["BadRows"] != expected["bad_rows"]:
        raise RuntimeError(f"Result or BadRows counter mismatch for {mode}")

    if counters["Map output records"] != expected["valid_rows"]:
        raise RuntimeError(f"Map output counter mismatch for {mode}")

    summary = {"mode": mode, "counters": counters, "totals": totals, "verified": True}
    (ARTIFACTS / f"hadoop-{mode}.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary, indent=2), flush=True)

    return summary


def hadoop():
    expected = manifest()
    report = fsck("hdfs-healthy.log")

    if expected["bytes"] < 200 * 1024 * 1024:
        raise RuntimeError("Dataset is too small")

    blocks = math.ceil(expected["bytes"] / (32 * 1024 * 1024))

    if len(re.findall(r"Live_repl=3", report)) != blocks:
        raise RuntimeError("Expected three live replicas for every block")

    plain = parse_job("plain", expected)
    combined = parse_job("combined", expected)

    if combined["counters"]["Reduce input records"] >= plain["counters"]["Reduce input records"]:
        raise RuntimeError("Combiner did not reduce reducer input")

    print("Hadoop: outputs and counters verified", flush=True)


def wait_nodes(count):
    deadline = time.monotonic() + 150

    while time.monotonic() < deadline:
        result = client("hdfs", "dfsadmin", "-report")

        if f"Live datanodes ({count})" in result.stdout:
            return result.stdout

        time.sleep(2)

    raise RuntimeError(f"Timed out waiting for {count} live DataNodes")


def wait_file_replicas(replicas, block_count, filename):
    deadline = time.monotonic() + 150
    expected_under_replicated = block_count if replicas < 3 else 0

    while time.monotonic() < deadline:
        report = fsck(filename)
        live_replicas = [int(value) for value in re.findall(r"Live_repl=(\d+)", report)]
        match = re.search(r"Under-replicated blocks:\s*(\d+)", report)
        under_replicated = int(match[1]) if match else None
        observation = {
            "checked_at_utc": datetime.now(timezone.utc).isoformat(),
            "target_live_replicas": replicas,
            "live_replicas_per_block": live_replicas,
            "under_replicated_blocks": under_replicated,
        }

        with (ARTIFACTS / "hdfs-replication-observations.jsonl").open("a") as stream:
            stream.write(json.dumps(observation) + "\n")

        if (len(live_replicas) == block_count
                and all(value == replicas for value in live_replicas)
                and under_replicated == expected_under_replicated):
            return report

        time.sleep(2)

    raise RuntimeError(f"Timed out waiting for {replicas} live replicas per block")


def failure(allow_missing_hypothesis=False):
    hypothesis = ARTIFACTS / "hypothesis.txt"

    if not allow_missing_hypothesis and (not hypothesis.exists() or not hypothesis.read_text().strip()):
        raise RuntimeError("Write your hypothesis to artifacts/hypothesis.txt before the experiment")

    expected = manifest()
    block_count = math.ceil(expected["bytes"] / 33554432)
    before = hypothesis.read_bytes() if hypothesis.exists() else b""
    checkpoint = {
        "recorded_before_stop_utc": datetime.now(timezone.utc).isoformat(),
        "hypothesis_sha256": hashlib.sha256(before).hexdigest(),
        "hypothesis": before.decode(),
        "hypothesis_provided_before_experiment": bool(before.strip()),
    }
    (ARTIFACTS / "hypothesis-before-stop.json").write_text(json.dumps(checkpoint, ensure_ascii=False, indent=2) + "\n")
    fsck("hdfs-before-stop.log")

    try:
        command(COMPOSE + ["stop", "-t", "10", "datanode-3"], filename="datanode-stop.log")
        wait_nodes(2)
        wait_file_replicas(2, block_count, "hdfs-degraded.log")

        read = client(
            "bash", "-o", "pipefail", "-c", "hdfs dfs -cat /events/events.csv | sha256sum",
            filename="hdfs-degraded-read.log",
        )

        if expected["sha256"] not in read.stdout:
            raise RuntimeError("Full-file read checksum mismatch")

        parse_job("degraded", expected)
    finally:
        command(COMPOSE + ["start", "datanode-3"], filename="datanode-start.log")
        wait_nodes(3)
        client("hdfs", "dfs", "-setrep", "-w", "3", "/events/events.csv", timeout=180)
        wait_file_replicas(3, block_count, "hdfs-restored.log")

    print("Failure experiment: read checksum, MapReduce and replication recovery verified", flush=True)


def ch(query, filename=None, user="default", fmt="PrettyCompactMonoBlock", allowed=(0,)):
    secret_name = "CLICKHOUSE_PASSWORD" if user == "default" else "ANALYST_PASSWORD"
    credentials = dict(line.split("=", 1) for line in (ROOT / ".env").read_text().splitlines())
    args = COMPOSE + [
        "exec", "-T", "-e", f"CH_TEST_PASSWORD={credentials[secret_name]}", "clickhouse",
        "bash", "-c",
        'exec clickhouse-client --user "$1" --password "$CH_TEST_PASSWORD" --multiquery --format "$2"'
        + (' --max_threads=2' if user == "default" else ''),
        "bash", user, fmt,
    ]
    result = subprocess.run(args, cwd=ROOT, input=query, text=True, stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT, timeout=180)

    if filename:
        (ARTIFACTS / filename).write_text(f"SQL ({user})\n{query}\n\n{result.stdout}")

    if result.returncode not in allowed:
        raise RuntimeError(f"ClickHouse query failed ({result.returncode}): {result.stdout[-2000:]}")

    return result


def clickhouse():
    checks = """
SELECT count(), min(event_time), max(event_time), min(user_id), max(user_id),
       uniqExact(toYYYYMM(event_time)), countIf(event_type IN ('view', 'click') AND amount != 0)
FROM homework.events;
"""
    verified = ch(checks, fmt="TSV").stdout.strip().split("\t")

    if len(verified) != 7 or verified[0] != "10000000" or verified[-2:] != ["3", "0"]:
        raise RuntimeError(f"ClickHouse data validation failed: {verified}")

    if verified[3:5] != ["1", "100000"]:
        raise RuntimeError("Unexpected user_id range")

    metadata = checks + """
SELECT event_type, count(), round(count() / 10000000 * 100, 2) AS percent FROM homework.events GROUP BY event_type ORDER BY count() DESC;
SELECT partition, sum(rows) AS rows FROM system.parts WHERE active AND database='homework' AND table='events' GROUP BY partition ORDER BY partition;
SHOW CREATE TABLE homework.events;
SHOW CREATE SETTINGS PROFILE analyst_profile;
SHOW CREATE QUOTA analyst_hourly;
SHOW GRANTS FOR analyst_ro;
SELECT name, auth_type FROM system.users WHERE name IN ('default', 'analyst_ro') ORDER BY name;
"""
    ch(metadata, filename="clickhouse-checks.log")
    queries = [query.strip() for query in (ROOT / "clickhouse/queries.sql").read_text().split(";") if query.strip()]

    for index, query in enumerate(queries, start=1):
        if index == 1:
            ch(query, filename="clickhouse-hourly-full.tsv", fmt="TSV")
            query += "\nLIMIT 15"

        ch(query, filename=f"clickhouse-query-{index}.log", user="analyst_ro")

    ch("SELECT getSetting('readonly'), getSetting('max_memory_usage'), getSetting('max_execution_time');",
       filename="clickhouse-analyst-settings.log", user="analyst_ro")
    denied = ch("INSERT INTO homework.events SELECT * FROM homework.events LIMIT 0;",
                filename="clickhouse-write-denied.log", user="analyst_ro", allowed=tuple(range(256)))

    if denied.returncode == 0 or not any(code in denied.stdout for code in ("READONLY", "ACCESS_DENIED")):
        raise RuntimeError("Read-only write rejection was not verified")

    print("ClickHouse: 10000000 rows, 3 months, distributions, queries and read-only access verified", flush=True)


def redis():
    for concurrency in (1, 10, 50):
        result = command(
            COMPOSE + ["run", "--rm", "--no-deps", "-T", "redis-load", "python", "/work/redis/load.py",
                       "--operations", "10000", "--concurrency", str(concurrency)],
            filename=f"redis-c{concurrency}.log",
        )
        start = result.stdout.find("{\n")
        data = json.loads(result.stdout[start:])
        (ARTIFACTS / f"redis-c{concurrency}.json").write_text(json.dumps(data, indent=2) + "\n")
        print(json.dumps({key: data[key] for key in ("concurrency", "operations_per_second", "p95_ms", "errors", "correct_top10")}), flush=True)

    before = command(COMPOSE + ["exec", "-T", "redis", "redis-cli", "--raw", "ZREVRANGE", "homework:leaderboard", "0", "9", "WITHSCORES"]).stdout
    command(COMPOSE + ["restart", "redis"])

    for _ in range(30):
        ready = command(COMPOSE + ["exec", "-T", "redis", "redis-cli", "ping"], allowed=tuple(range(256)))

        if ready.stdout.strip() == "PONG":
            break

        time.sleep(1)

    after = command(COMPOSE + ["exec", "-T", "redis", "redis-cli", "--raw", "ZREVRANGE", "homework:leaderboard", "0", "9", "WITHSCORES"]).stdout

    if before != after or not after.strip():
        raise RuntimeError("Redis AOF recovery mismatch")

    (ARTIFACTS / "redis-aof-recovery.log").write_text("Top-10 before restart equals top-10 after restart: PASS\n" + after)
    print("Redis: load correctness and AOF restart recovery verified", flush=True)


def quota():
    user = "quota_probe_" + secrets.token_hex(4)
    password = secrets.token_hex(24)
    digest = hashlib.sha256(password.encode()).hexdigest()
    ch(f"CREATE USER {user} IDENTIFIED WITH sha256_hash BY '{digest}' SETTINGS PROFILE analyst_profile;"
       f"ALTER QUOTA analyst_hourly TO analyst_ro, {user};")
    successes = 0
    rejections = 0

    try:
        authorization = base64.b64encode(f"{user}:{password}".encode()).decode()

        for _ in range(101):
            request = urllib.request.Request(
                "http://127.0.0.1:8123/", data=b"SELECT number FROM numbers(1)",
                headers={"Authorization": f"Basic {authorization}"},
            )

            try:
                with urllib.request.urlopen(request, timeout=10) as response:
                    if response.read().strip() != b"0":
                        raise RuntimeError("Unexpected quota probe response")

                successes += 1
            except urllib.error.HTTPError as error:
                message = error.read().decode()

                if "QUOTA_EXCEEDED" not in message:
                    raise RuntimeError(message)

                rejections += 1
    finally:
        ch(f"ALTER QUOTA analyst_hourly TO analyst_ro; DROP USER IF EXISTS {user};")

    result = {"quota": "analyst_hourly", "successful_queries": successes,
              "quota_rejections": rejections, "probe_user_removed": True,
              "analyst_quota_not_consumed_by_probe": True}
    (ARTIFACTS / "clickhouse-quota.json").write_text(json.dumps(result, indent=2) + "\n")

    if successes != 100 or rejections != 1:
        raise RuntimeError(f"Unexpected quota enforcement: {result}")

    print(json.dumps(result, indent=2), flush=True)


if __name__ == "__main__":
    ARTIFACTS.mkdir(exist_ok=True)
    parser = argparse.ArgumentParser()
    parser.add_argument("part", choices=("hadoop", "failure", "clickhouse", "redis", "quota"))
    parser.add_argument("--allow-missing-hypothesis", action="store_true")
    args = parser.parse_args()

    if args.part == "failure":
        failure(args.allow_missing_hypothesis)
    else:
        globals()[args.part]()
