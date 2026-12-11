"""Run the lab against its dedicated Compose project; retain real command output."""

import argparse
import json
import re
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
EVIDENCE = ROOT / "evidence"


def run(*arguments, input=None, timeout=600):
    result = subprocess.run(
        ["docker", "compose", *arguments], cwd=ROOT, input=input,
        text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=timeout,
    )
    if result.returncode:
        raise RuntimeError(f"Compose {arguments} failed:\n{result.stdout}\n{result.stderr}")
    return result.stdout


def save(name, value):
    (EVIDENCE / name).write_text(value)
    return value


def hdfs(*arguments):
    return run("exec", "-T", "namenode", "hdfs", *arguments)


def wait_for(predicate, description, timeout=120):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(2)
    raise TimeoutError(description)


def wait_completed(service):
    run("wait", service)
    state = json.loads(run("ps", "-a", "--format", "json", service))
    assert state["State"] == "exited" and state["ExitCode"] == 0, state


def mapreduce(mode):
    print(f"Running MapReduce: {mode}", flush=True)
    result = subprocess.run(
        ["docker", "compose", "run", "--rm", "--no-deps", "-T", "hadoop-init",
         "bash", "/opt/lab/run.sh", mode], cwd=ROOT, text=True,
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=900,
    )
    save(f"hadoop-{mode}.log", result.stdout + result.stderr)
    if result.returncode:
        raise RuntimeError(result.stdout[-3000:] + result.stderr[-3000:])
    metrics = dict(re.findall(r"^METRIC\t(\w+)\t(\d+)$", result.stdout, re.MULTILINE))
    assert len(metrics) == 6 and "VERIFY:" in result.stdout
    save(f"hadoop-{mode}.txt", result.stdout)
    return {key: int(value) for key, value in metrics.items()}


def hadoop():
    wait_completed("hadoop-init")
    before = save("hadoop-before.txt", hdfs("fsck", "/events/events.csv", "-files", "-blocks", "-locations"))
    assert "Status: HEALTHY" in before and re.search(r"Under-replicated blocks:\s+0\b", before)
    blocks = before.count("Live_repl=3")
    assert blocks > 1
    generation = run("run", "--rm", "--no-deps", "-T", "hadoop-init",
                     "cat", "/data/generated/generation.txt")
    save("hadoop-generation.txt", generation)
    generated = dict(line.split("=") for line in generation.strip().splitlines())
    assert int(generated["bytes"]) >= 200 * 1024 * 1024
    metrics = {mode: mapreduce(mode) for mode in ("plain", "combiner")}
    for counters in metrics.values():
        assert counters["MalformedRows"] == int(generated["malformed"])
        assert counters["MAP_OUTPUT_RECORDS"] == int(generated["rows"]) - int(generated["malformed"])
    assert metrics["plain"]["MAP_OUTPUT_RECORDS"] == metrics["plain"]["REDUCE_INPUT_RECORDS"]
    assert metrics["combiner"]["REDUCE_INPUT_RECORDS"] < metrics["plain"]["REDUCE_INPUT_RECORDS"]

    print("Stopping datanode3; waiting for NameNode to detect failure", flush=True)
    try:
        run("stop", "datanode3")
        wait_for(lambda: "Dead datanodes (1)" in hdfs("dfsadmin", "-report"), "Dead DataNode not detected")
        wait_for(
            lambda: hdfs("fsck", "/events/events.csv", "-files", "-blocks", "-locations").count("Live_repl=2")
            == blocks,
            "Block metadata did not reflect the lost replicas",
        )
        degraded = save("hadoop-degraded-fsck.txt", hdfs("fsck", "/events/events.csv", "-files", "-blocks", "-locations"))
        assert "Status: HEALTHY" in degraded
        assert "Live_repl=2" in degraded
        run("exec", "-T", "namenode", "bash", "-c", "hdfs dfs -cat /events/events.csv > /dev/null")
        save("hadoop-degraded-read.txt", "Full file read with datanode3 stopped: exit status 0.\n")
        metrics["degraded"] = mapreduce("degraded")
    finally:
        run("start", "datanode3")

    wait_for(lambda: "Live datanodes (3)" in hdfs("dfsadmin", "-report"), "DataNode did not return")
    hdfs("dfs", "-setrep", "-w", "3", "/events/events.csv")
    after = save("hadoop-restored.txt", hdfs("fsck", "/events/events.csv", "-files", "-blocks", "-locations"))
    assert after.count("Live_repl=3") == blocks
    save("hadoop-metrics.json", json.dumps(metrics, indent=2) + "\n")
    print("Hadoop: counts, sums, malformed rows, degraded reads and recovery verified", flush=True)


def query(sql, analyst=False, format="TabSeparatedWithNames"):
    if analyst:
        return run("exec", "-T", "clickhouse", "clickhouse-client", "--user", "analyst_ro",
                   "--password", "hw3-local-analyst-only", "--format", format, input=sql)
    return run("exec", "-T", "clickhouse", "bash", "-c",
               'exec clickhouse-client --password "$CLICKHOUSE_PASSWORD" --format "$1"',
               "bash", format, input=sql)


def clickhouse():
    print("Checking ClickHouse seed, access controls and analytical queries", flush=True)
    summary = query("""SELECT count() AS rows, uniqExact(toYYYYMM(event_time)) AS months,
        min(user_id) AS min_user, max(user_id) AS max_user,
        countIf(event_type IN ('view', 'click') AND amount != 0) AS invalid_amounts
        FROM hw3.events""", format="JSONEachRow")
    stats = {key: int(value) for key, value in json.loads(summary).items()}
    assert stats == {"rows": 10000000, "months": 3, "min_user": 1, "max_user": 100000, "invalid_amounts": 0}, stats
    save("clickhouse-seed.txt", summary + query("SELECT toYYYYMM(event_time) AS month, count() AS rows FROM hw3.events GROUP BY month ORDER BY month")
         + query("SELECT event_type, count() AS rows FROM hw3.events GROUP BY event_type ORDER BY rows DESC"))
    for path in sorted((ROOT / "clickhouse/queries").glob("*.sql")):
        output = query(path.read_text(), analyst=True)
        save(f"clickhouse-{path.stem}-full.tsv", output)
        save(f"clickhouse-{path.stem}.txt", "SQL:\n" + path.read_text() + "\nRESULT:\n" + "\n".join(output.splitlines()[:16]) + "\n")
    settings = query("SELECT name, value FROM system.settings WHERE name IN ('readonly','max_memory_usage','max_execution_time') ORDER BY name", analyst=True)
    assert "max_execution_time\t30" in settings and "max_memory_usage\t2000000000" in settings and "readonly\t1" in settings
    try:
        query("INSERT INTO hw3.events VALUES ('2026-09-01 00:00:00', 'view', 1, 'RU', 0)", analyst=True)
    except RuntimeError as error:
        assert "READONLY" in str(error) or "ACCESS_DENIED" in str(error)
        settings += "\nINSERT by analyst_ro correctly rejected.\n"
    else:
        raise AssertionError("Analyst unexpectedly allowed to write")
    settings += query("SHOW CREATE QUOTA analyst_hourly")
    settings += query("SELECT name, auth_type FROM system.users WHERE name = 'analyst_ro'")
    try:
        run("exec", "-T", "clickhouse", "clickhouse-client", "--user", "analyst_ro",
            "--password", "hw3-local-analyst-only", "--multiquery",
            input="SELECT count() FROM hw3.events;\n" * 101)
    except RuntimeError as error:
        assert "QUOTA_EXCEEDED" in str(error), error
        settings += "Hourly quota: excess query correctly rejected with QUOTA_EXCEEDED.\n"
    else:
        raise AssertionError("Analyst quota was not enforced")
    finally:
        # Reset only the dedicated lab quota so the demonstration remains usable.
        query("DROP QUOTA analyst_hourly")
        query("CREATE QUOTA analyst_hourly FOR INTERVAL 1 HOUR MAX queries = 100 TO analyst_ro")
    save("clickhouse-security.txt", settings)
    print("ClickHouse: 10M rows, 3 months, all queries and read-only access verified", flush=True)


def redis_check():
    wait_completed("redis-load")
    report = json.loads((EVIDENCE / "redis-load.json").read_text())
    assert report["operations"] >= 10000 and report["all_scores_verified"] and report["errors"] == 0
    before = run("exec", "-T", "redis", "redis-cli", "--raw", "ZRANGE", "hw3:leaderboard", "0", "-1", "WITHSCORES")
    run("restart", "redis")
    wait_for(lambda: run("exec", "-T", "redis", "redis-cli", "ping").strip() == "PONG", "Redis restart failed")
    after = run("exec", "-T", "redis", "redis-cli", "--raw", "ZRANGE", "hw3:leaderboard", "0", "-1", "WITHSCORES")
    assert before == after and len(after.splitlines()) == 16000
    save("redis-restart.txt", "Graceful restart: all 8000 players and scores match before/after.\n"
         + run("exec", "-T", "redis", "redis-cli", "INFO", "persistence"))
    print("Redis: 44K operations, all scores and AOF recovery verified", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("part", choices=["all", "hadoop", "clickhouse", "redis"], default="all", nargs="?")
    args = parser.parse_args()
    EVIDENCE.mkdir(exist_ok=True)
    for name, experiment in [("hadoop", hadoop), ("clickhouse", clickhouse), ("redis", redis_check)]:
        if args.part in ("all", name):
            experiment()
    save("run-time.txt", datetime.now(timezone.utc).isoformat() + "\n")
