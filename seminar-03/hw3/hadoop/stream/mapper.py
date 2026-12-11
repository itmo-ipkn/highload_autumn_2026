#!/usr/bin/env python
"""Hadoop Streaming mapper.

Input line (CSV): event_id,user_id,type,produced_at,amount
Output pair:      event_type \t <count>,<amount_in_cents>

Malformed lines are skipped and counted in a custom counter
(DataQuality/BadRecords), which is what task 3 asks for.

Written to run under the interpreter that ships in apache/hadoop:3.4.1
(Python 2.7) and under Python 3.
"""
import sys

VALID_TYPES = ("view", "click", "add_to_cart", "purchase", "refund")


def emit(key, value):
    sys.stdout.write("%s\t%s\n" % (key, value))


def counter(group, name, amount):
    # Streaming protocol: the framework reads counter lines from stderr.
    sys.stderr.write("reporter:counter:%s,%s,%d\n" % (group, name, amount))


def parse(line):
    parts = line.rstrip("\r\n").split(",")
    if len(parts) != 5:
        return None
    event_id, user_id, event_type, produced_at, amount = parts
    if not event_id or not event_type or not produced_at:
        return None
    if event_type not in VALID_TYPES:
        return None
    if not user_id.isdigit():
        return None
    try:
        cents = int(round(float(amount) * 100))
    except (ValueError, OverflowError):
        return None
    if cents < 0:
        return None
    return event_type, cents


def main():
    bad = 0
    good = 0
    for line in sys.stdin:
        if not line.strip():
            continue
        parsed = parse(line)
        if parsed is None:
            bad += 1
            counter("DataQuality", "BadRecords", 1)
            continue
        good += 1
        emit(parsed[0], "1,%d" % parsed[1])
    counter("DataQuality", "GoodRecords", good)
    if bad:
        counter("DataQuality", "BadRecordsTotal", bad)


if __name__ == "__main__":
    main()
