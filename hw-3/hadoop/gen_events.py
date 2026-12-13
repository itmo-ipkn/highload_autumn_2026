#!/usr/bin/env python3
"""Генератор CSV с событиями: event_id,user_id,type,produced_at,amount.

Пишет файл в stdout, ожидаемые итоги (число строк по типам, суммы, битые строки, md5) -
в JSON-манифест. По манифесту потом проверяется результат MapReduce.

Только stdlib: скрипт запускается в образе apache/hadoop (Python 3.10).
"""

import argparse
import bisect
import hashlib
import json
import random
import sys
import time

HEADER = "event_id,user_id,type,produced_at,amount"
TYPES = ("view", "click", "add_to_cart", "purchase", "refund")
WEIGHTS = (0.55, 0.25, 0.10, 0.07, 0.03)
CUM_WEIGHTS = [sum(WEIGHTS[: i + 1]) for i in range(len(WEIGHTS))]
FREE_TYPES = ("view", "click")
START = 1788220800  # 2026-09-01T00:00:00Z
PERIOD_S = 91 * 86400  # сентябрь - ноябрь
USERS = 100_000
BAD_RATE = 0.002
BAD_REASONS = ("fields", "event_id", "user_id", "type", "produced_at", "amount")
CHUNK = 1 << 20


def amount_cents(rng: random.Random, kind: str) -> int:
    if kind in FREE_TYPES:
        return 0
    # логнормальное: медиана ~40, длинный хвост
    return max(1, round(rng.lognormvariate(3.7, 0.9) * 100))


def fmt_amount(cents: int) -> str:
    return f"{cents // 100}.{cents % 100:02d}"


def corrupt(rng: random.Random, fields: list) -> tuple:
    """Портит ровно одно поле строки - причина однозначна для mapper."""
    reason = rng.choice(BAD_REASONS)
    f = list(fields)
    if reason == "fields":
        return reason, ",".join(f[:4]) if rng.random() < 0.5 else ",".join(f) + ",extra"
    if reason == "event_id":
        f[0] = rng.choice(("", "-1", "id-" + f[0]))
    elif reason == "user_id":
        f[1] = rng.choice(("", "0", "-7", "user" + f[1]))
    elif reason == "type":
        f[2] = rng.choice(("", "VIEW", "add to cart", "purchase!"))
    elif reason == "produced_at":
        f[3] = rng.choice(("", "2026-13-01T00:00:00Z", "01.10.2026 10:00", f[3][:10]))
    else:
        f[4] = rng.choice(("", "N/A", "-5.00", "12.345", "NaN"))
    return reason, ",".join(f)


def generate(out, size_mb: float, seed: int) -> dict:
    rng = random.Random(seed)
    target = int(size_mb * 1024 * 1024)
    md5 = hashlib.md5()
    by_type = {t: {"count": 0, "amount_cents": 0} for t in TYPES}
    bad = dict.fromkeys(BAD_REASONS, 0)
    written = 0
    rows = 0
    buf = [HEADER]
    buf_len = len(HEADER) + 1

    def flush():
        nonlocal written, buf, buf_len
        data = ("\n".join(buf) + "\n").encode()
        md5.update(data)
        out.write(data)
        written += len(data)
        buf = []
        buf_len = 0

    while written + buf_len < target:
        rows += 1
        kind = TYPES[bisect.bisect(CUM_WEIGHTS, rng.random() * CUM_WEIGHTS[-1])]
        cents = amount_cents(rng, kind)
        ts = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(START + rng.randrange(PERIOD_S)))
        fields = [str(rows), str(rng.randint(1, USERS)), kind, ts, fmt_amount(cents)]
        if rng.random() < BAD_RATE:
            reason, line = corrupt(rng, fields)
            bad[reason] += 1
        else:
            line = ",".join(fields)
            by_type[kind]["count"] += 1
            by_type[kind]["amount_cents"] += cents
        buf.append(line)
        buf_len += len(line) + 1
        if buf_len >= CHUNK:
            flush()
    if buf:
        flush()
    out.flush()
    return {
        "seed": seed,
        "bytes": written,
        "md5": md5.hexdigest(),
        "rows": rows,
        "map_input_records": rows + 1,  # + заголовок
        "good": sum(v["count"] for v in by_type.values()),
        "bad_total": sum(bad.values()),
        "bad": bad,
        "by_type": by_type,
    }


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--size-mb", type=float, default=250)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--manifest", required=True, help="куда записать JSON с ожидаемыми итогами")
    args = p.parse_args(argv)
    manifest = generate(sys.stdout.buffer, args.size_mb, args.seed)
    with open(args.manifest, "w", encoding="utf-8") as f:
        json.dump(manifest, f, ensure_ascii=False, indent=2)
    print(
        f"сгенерировано {manifest['rows']} строк, {manifest['bytes']} байт, битых {manifest['bad_total']}",
        file=sys.stderr,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
