#!/usr/bin/env python3
"""Отчёты части 1, запускаются в контейнере client.

  report.py fsck PATH                      - fsck и сводка: блоки, реплики по DataNode
  report.py check OUT_DIR JOB_LOG          - результат задачи и счётчики против манифеста
  report.py compare LOG_NO_COMB LOG_COMB   - счётчики без combiner и с ним

Только stdlib, Python 3.10.
"""

import json
import re
import subprocess
import sys
from collections import defaultdict

MANIFEST = "/data/events/_manifest.json"
MB = 1024 * 1024


def sh(*cmd: str) -> str:
    return subprocess.run(cmd, check=True, capture_output=True, text=True).stdout


def hdfs_cat(path: str) -> str:
    return sh("hdfs", "dfs", "-cat", path)


# ---------- fsck ----------

BLOCK_RE = re.compile(r"^(\d+)\. (\S+) len=(\d+) Live_repl=(\d+)\s+\[(.*)\]")
NODE_RE = re.compile(r"DatanodeInfoWithStorage\[([\d.]+):\d+,")


def datanode_names() -> dict:
    """IP -> имя DataNode из dfsadmin -report (живые и мёртвые)."""
    names = {}
    ip = None
    for line in sh("hdfs", "dfsadmin", "-report").splitlines():
        if line.startswith("Name: "):
            ip = line.split()[1].rsplit(":", 1)[0]
        elif line.startswith("Hostname: ") and ip:
            names[ip] = line.split()[1].split(".")[0]
            ip = None
    return names


def fsck(path: str) -> int:
    out = subprocess.run(
        ["hdfs", "fsck", path, "-files", "-blocks", "-locations"],
        capture_output=True,
        text=True,
    ).stdout
    print(out.rstrip())
    names = datanode_names()
    blocks = []
    per_node = defaultdict(int)
    for line in out.splitlines():
        m = BLOCK_RE.match(line.strip())
        if not m:
            continue
        nodes = [names.get(ip, ip) for ip in NODE_RE.findall(m.group(5))]
        for n in nodes:
            per_node[n] += 1
        blocks.append((int(m.group(1)), int(m.group(3)), int(m.group(4)), nodes))
    print("\n== сводка ==")
    print(f"{'блок':>4}  {'размер, МБ':>10}  {'живых реплик':>12}  DataNode")
    for idx, size, live, nodes in blocks:
        print(f"{idx:>4}  {size / MB:>10.1f}  {live:>12}  {', '.join(sorted(nodes))}")
    print("реплик на DataNode: " + ", ".join(f"{n} {c}" for n, c in sorted(per_node.items())))
    keep = (
        "Status:",
        "Under-replicated blocks:",
        "Missing blocks:",
        "Number of data-nodes:",
        "Total blocks (validated):",
    )
    for line in out.splitlines():
        if line.strip().startswith(keep):
            print(line.strip())
    return 0


# ---------- счётчики ----------

COUNTER_RE = re.compile(r"^\s+([A-Za-z_][\w .():-]*?)=(\d+)$")


def counters(log_path: str) -> dict:
    with open(log_path, encoding="utf-8") as f:
        lines = f.read().splitlines()
    res = {}
    started = False
    for line in lines:
        if "Counters:" in line:
            started = True
            continue
        if started:
            m = COUNTER_RE.match(line)
            if m:
                res[m.group(1).strip()] = int(m.group(2))
    for line in lines:
        if line.startswith("elapsed_s="):
            res["elapsed_s"] = int(line.split("=", 1)[1])
    return res


def check(out_dir: str, log_path: str) -> int:
    manifest = json.loads(hdfs_cat(MANIFEST))
    got = {}
    for line in hdfs_cat(f"{out_dir}/part-*").splitlines():
        kind, count, amount = line.split("\t")
        rub, kop = amount.split(".")
        got[kind] = (int(count), int(rub) * 100 + int(kop))
    ok = True
    print(f"{'type':<12} {'событий':>9} {'сумма amount':>15}  проверка")
    for kind, exp in manifest["by_type"].items():
        g = got.pop(kind, (0, 0))
        e = (exp["count"], exp["amount_cents"])
        good = g == e
        ok &= good
        mark = "OK" if good else f"ожидалось {e[0]} / {e[1] / 100:.2f}"
        print(f"{kind:<12} {g[0]:>9} {g[1] / 100:>15.2f}  {mark}")
    if got:
        ok = False
        print(f"лишние типы в результате: {sorted(got)}")
    c = counters(log_path)
    checks = [
        ("Map input records", c.get("Map input records"), manifest["map_input_records"]),
        ("Map output records", c.get("Map output records"), manifest["good"]),
        ("HW3 BAD_LINES", c.get("BAD_LINES"), manifest["bad_total"]),
    ]
    for reason, n in manifest["bad"].items():
        checks.append((f"HW3 BAD_{reason.upper()}", c.get(f"BAD_{reason.upper()}", 0), n))
    print()
    for name, value, expected in checks:
        good = value == expected
        ok &= good
        print(f"{name:<22} {value!s:>9}  {'OK' if good else f'ожидалось {expected}'}")
    print("\nOK: результат и счётчики совпадают с манифестом" if ok else "\nFAIL")
    return 0 if ok else 1


COMPARE = [
    "Launched map tasks",
    "Map input records",
    "Map output records",
    "Map output materialized bytes",
    "Combine input records",
    "Combine output records",
    "Spilled Records",
    "Reduce shuffle bytes",
    "Reduce input groups",
    "Reduce input records",
    "Reduce output records",
    "BAD_LINES",
    "elapsed_s",
]


def compare(log_a: str, log_b: str) -> int:
    a, b = counters(log_a), counters(log_b)
    print(f"{'счётчик':<30} {'без combiner':>14} {'с combiner':>14}")
    for name in COMPARE:
        print(f"{name:<30} {a.get(name, 0):>14,} {b.get(name, 0):>14,}".replace(",", " "))
    mo, ri = b.get("Map output records", 0), b.get("Reduce input records", 0)
    if ri:
        print(f"\nс combiner в reduce пришло в {mo / ri:,.0f} раз меньше записей".replace(",", " "))
    # combiner сработал: в reduce пришло меньше записей, чем без него, а итог тот же
    ok = (
        b.get("Combine input records", 0) > 0
        and 0 < ri < a.get("Reduce input records", 0)
        and a.get("Reduce output records") == b.get("Reduce output records")
    )
    print("OK: combiner уменьшил вход reduce" if ok else "FAIL: combiner не уменьшил вход reduce")
    return 0 if ok else 1


def main(argv: list) -> int:
    if len(argv) == 2 and argv[0] == "fsck":
        return fsck(argv[1])
    if len(argv) == 3 and argv[0] == "check":
        return check(argv[1], argv[2])
    if len(argv) == 3 and argv[0] == "compare":
        return compare(argv[1], argv[2])
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
