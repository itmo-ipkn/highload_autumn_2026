"""Check the reports from one complete run of scripts/check.sh."""

import re
import sys
from pathlib import Path


def require(condition, message):
    if not condition:
        raise SystemExit(f"FAIL: {message}")


def counter(job, name):
    match = re.search(rf"^{name}=(\d+)$", job, re.MULTILINE)
    require(match, f"missing {name}")
    return int(match.group(1))


def totals(job):
    return dict(
        (kind, (int(n), amount))
        for kind, n, amount in re.findall(r"^(\w+)\s+(\d+)\s+(\d+\.\d\d)$", job, re.MULTILINE)
    )


def hdfs(folder):
    blocks = (folder / "blocks.txt").read_text()
    size = re.search(r"events\.csv (\d+) bytes", blocks)
    require(size and int(size.group(1)) >= 200 * 1024**2, "CSV smaller than 200 MiB")
    live = re.findall(r"Live_repl=(\d+)", blocks)
    require(len(live) > 1 and set(live) == {"3"}, "block count or initial replication")

    plain, combined = (folder / "compare.txt").read_text().split("Job: combined")
    degraded, restored = (folder / "failure.txt").read_text().split("After restarting dn3")
    for report, expected in ((degraded, len(live)), (restored, 0)):
        match = re.search(r"Under-replicated blocks:\s+(\d+)", report, re.IGNORECASE)
        require(match and int(match.group(1)) == expected, "replica count after failure or recovery")
    read_size = re.search(r"CSV bytes read from the surviving replicas:\s+(\d+)", degraded)
    require(read_size and read_size.group(1) == size.group(1), "CSV size mismatch with two DataNodes")
    require(len(totals(plain)) == 5, "expected five groups")
    require(all(n == 600_000 for n, _ in totals(plain).values()), "event counts by type")
    for job in (plain, combined, degraded):
        require(counter(job, "BadRows") == 30, "malformed rows")
        require(counter(job, "Map output records") == 3_000_000, "map output")
        require(totals(job) == totals(plain), "aggregation results differ")
    require(counter(plain, "Reduce input records") == 3_000_000, "plain reduce input")
    require(0 < counter(combined, "Reduce input records") < 3_000_000, "combiner did not reduce input")


def clickhouse(folder):
    stats = (folder / "stats.tsv").read_text().strip().split("\t")
    require(stats[1:] == ["10000000", "1", "100000", "202601", "202603", "3", "0"],
            "row count, user range, dates or amounts")
    hours = (folder / "hourly.tsv").read_text().splitlines()
    require(len(hours) == 90 * 24 * 5, "expected five groups per hour of Q1 2026")
    require(sum(int(row.split("\t")[2]) for row in hours) == 10_000_000, "hourly coverage")
    purchases = (folder / "purchases.tsv").read_text().splitlines()
    require(len(purchases) == 10, "expected top ten buyers")
    countries = (folder / "countries.tsv").read_text().splitlines()
    require(len(countries) == 6, "expected six countries")


def redis(folder):
    # The load generator checks every key. Also check the saved summaries on replay.
    for mode, keys, waves in (("many", 40, 1), ("hot", 1, 1), ("reset", 1, 2)):
        report = (folder / f"{mode}.txt").read_text()
        replies = re.findall(r"^Allowed (\d+) \| Rejected (\d+)", report, re.MULTILINE)
        allowed = keys * 100
        expected = (str(allowed), str(8000 - allowed))
        require(replies == [expected] * waves, f"unexpected Redis replies in {mode}")
        if mode == "reset":
            require("After 5s: EXISTS=0" in report, "Redis key did not expire")


if __name__ == "__main__":
    results = Path(sys.argv[1])
    hdfs(results)
    clickhouse(results)
    redis(results)
    print("PASS: HDFS, MapReduce, ClickHouse and all four Redis waves.")
