"""Generate a CSV file with synthetic events for the HDFS / MapReduce part.

Columns: event_id,user_id,type,produced_at,amount

* event types have uneven weights (view >> click >> add_to_cart >> purchase >> refund);
* amount is 0.00 for view/click and log-normal for money events;
* ~0.2% of lines are deliberately broken (wrong field count, bad amount, unknown type,
  empty line, bad user_id) so the MapReduce job has something to count in its Counter.

Ground truth (per-type count and amount sum, broken lines by kind) is written next to the
CSV so the MapReduce result can be checked against it.
"""
import json
import os
import random
import sys
import time
from datetime import datetime, timezone

OUT_DIR = os.environ.get("OUT_DIR", "/gen")
TARGET_MB = int(os.environ.get("TARGET_MB", "220"))
SEED = int(os.environ.get("SEED", "42"))
BROKEN_RATE = float(os.environ.get("BROKEN_RATE", "0.002"))

TYPES = ["view", "click", "add_to_cart", "purchase", "refund"]
WEIGHTS = [60, 25, 9, 5, 1]
MONEY_PARAMS = {"add_to_cart": (3.6, 0.9), "purchase": (3.9, 1.0), "refund": (3.7, 0.8)}

START = int(datetime(2026, 9, 1, tzinfo=timezone.utc).timestamp())
SPAN = 91 * 24 * 3600


def main() -> None:
    os.makedirs(OUT_DIR, exist_ok=True)
    path = os.path.join(OUT_DIR, "events.csv")
    done_flag = os.path.join(OUT_DIR, "_DONE")
    if os.path.exists(done_flag):
        print(f"{path} already generated, skipping", flush=True)
        return

    rnd = random.Random(SEED)
    target = TARGET_MB * 1024 * 1024
    stats = {t: {"count": 0, "amount_cents": 0} for t in TYPES}
    broken = {"bad_field_count": 0, "bad_amount": 0, "unknown_type": 0, "empty_line": 0, "bad_user_id": 0}
    written = 0
    lines = 0
    t0 = time.time()
    choices = rnd.choices
    getrandbits = rnd.getrandbits
    randrange = rnd.randrange
    lognorm = rnd.lognormvariate
    fmt_ts = lambda ts: datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    with open(path + ".tmp", "w", buffering=8 * 1024 * 1024) as f:
        header = "event_id,user_id,type,produced_at,amount\n"
        f.write(header)
        written += len(header)
        batch = []
        while written < target:
            for etype in choices(TYPES, WEIGHTS, k=10_000):
                event_id = f"{getrandbits(128):032x}"
                user_id = 1 + int(100_000 * rnd.random() ** 2)  # skewed: small ids are "heavy" users
                if user_id > 100_000:
                    user_id = 100_000
                ts = fmt_ts(START + randrange(SPAN))
                if etype in MONEY_PARAMS:
                    mu, sigma = MONEY_PARAMS[etype]
                    cents = max(1, min(int(round(lognorm(mu, sigma) * 100)), 9_999_999))
                else:
                    cents = 0
                line = f"{event_id},{user_id},{etype},{ts},{cents // 100}.{cents % 100:02d}\n"

                if rnd.random() < BROKEN_RATE:
                    kind = rnd.choice(list(broken))
                    broken[kind] += 1
                    if kind == "bad_field_count":
                        line = f"{event_id},{user_id},{etype},{ts}\n"
                    elif kind == "bad_amount":
                        line = f"{event_id},{user_id},{etype},{ts},N/A\n"
                    elif kind == "unknown_type":
                        line = f"{event_id},{user_id},???,{ts},0.00\n"
                    elif kind == "empty_line":
                        line = "\n"
                    else:
                        line = f"{event_id},user-{user_id},{etype},{ts},0.00\n"
                else:
                    stats[etype]["count"] += 1
                    stats[etype]["amount_cents"] += cents
                batch.append(line)
                written += len(line)
                lines += 1
            f.write("".join(batch))
            batch.clear()
            if lines % 500_000 < 10_000:
                print(f"  {lines:>10,} lines, {written / 2**20:7.1f} MiB", flush=True)

    os.replace(path + ".tmp", path)
    summary = {
        "file": path,
        "bytes": written,
        "lines_without_header": lines,
        "valid": sum(s["count"] for s in stats.values()),
        "broken": broken,
        "broken_total": sum(broken.values()),
        "per_type": {t: {"count": s["count"], "amount": f"{s['amount_cents'] // 100}.{s['amount_cents'] % 100:02d}"}
                     for t, s in stats.items()},
    }
    with open(os.path.join(OUT_DIR, "expected.json"), "w") as f:
        json.dump(summary, f, indent=2)
    open(done_flag, "w").close()
    print(json.dumps(summary, indent=2))
    print(f"generated {written / 2**20:.1f} MiB in {time.time() - t0:.1f}s", flush=True)


if __name__ == "__main__":
    sys.exit(main())
