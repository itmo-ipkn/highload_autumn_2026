#!/usr/bin/env python
"""Generate the events file that is loaded into HDFS.

CSV layout: event_id,user_id,type,produced_at,amount

Rows: 10_000_000 (462,199,100 bytes = 440.8 MB), which satisfies the "at least
200 MB" requirement and gives 14 blocks of the 32 MB block size.

Deliberately malformed rows (~1000) are injected so that the custom
DataQuality/BadRecords counter of the streaming job is non-zero:
  * wrong number of columns
  * unknown event type
  * non-numeric amount
  * negative amount
  * empty user_id
  * empty event_id

Python 2.7 / Python 3 compatible (the Hadoop image has Python 2.7).
"""
import datetime
import random
import sys

ROWS = int(sys.argv[1]) if len(sys.argv) > 1 else 10000000
OUT = sys.argv[2] if len(sys.argv) > 2 else "/tmp/events.csv"
BAD_ROWS = 1000

TYPES = ("view", "click", "add_to_cart", "purchase", "refund")
TYPE_WEIGHTS = (65, 15, 8, 7, 5)

# The same three-month window as the ClickHouse part: 2026-09-01 .. 2026-11-30.
START_TS = 1788220800
WINDOW_SECONDS = 90 * 24 * 3600

random.seed(20261212)


def pick(weights):
    total = sum(weights)
    r = random.randint(0, total - 1)
    acc = 0
    for i, w in enumerate(weights):
        acc += w
        if r < acc:
            return i
    return len(weights) - 1


def amount_for(event_type):
    if event_type in ("view", "click"):
        return 0.0
    # Uneven, long-tailed: exp(uniform) is the memory-light stand-in for a
    # lognormal distribution (no numpy inside the container).
    z = 1.0 + 1.4 * random.random()
    value = (exp_like(z) * (12.0 if event_type == "purchase" else 40.0))
    return round(value, 2)


def exp_like(z):
    # 3^z in [1, 27]: gives a long right tail without calling exp().
    return 3.0 ** z


def iso(ts):
    return datetime.datetime.utcfromtimestamp(ts).strftime("%Y-%m-%dT%H:%M:%SZ")


def bad_line(idx):
    kind = idx % 6
    if kind == 0:
        return "900000%d,42,purchase,2026-11-01T00:00:00Z" % idx
    if kind == 1:
        return "900000%d,42,hover,2026-11-01T00:00:00Z,10.00" % idx
    if kind == 2:
        return "900000%d,42,purchase,2026-11-01T00:00:00Z,abc" % idx
    if kind == 3:
        return "900000%d,42,refund,2026-11-01T00:00:00Z,-5.00" % idx
    if kind == 4:
        return "900000%d,,view,2026-11-01T00:00:00Z,0.00" % idx
    return ",42,click,2026-11-01T00:00:00Z,0.00"


def main():
    # Chosen with randint rather than random.sample(range(ROWS)): in Python 2.7
    # sample() materialises the whole 10M population as a list.
    bad_indexes = set()
    while len(bad_indexes) < BAD_ROWS:
        bad_indexes.add(random.randint(0, ROWS - 1))
    out = open(OUT, "w")
    for i in range(ROWS):
        if i in bad_indexes:
            out.write(bad_line(i) + "\n")
            continue
        event_type = TYPES[pick(TYPE_WEIGHTS)]
        ts = START_TS + random.randint(0, WINDOW_SECONDS)
        out.write("%d,%d,%s,%s,%.2f\n" % (i + 1, random.randint(1, 100000),
                                          event_type, iso(ts),
                                          amount_for(event_type)))
        if i % 1000000 == 0:
            sys.stderr.write("generated %d rows\n" % i)
    out.close()
    sys.stderr.write("done: %d rows, %d malformed\n" % (ROWS, BAD_ROWS))


if __name__ == "__main__":
    main()
