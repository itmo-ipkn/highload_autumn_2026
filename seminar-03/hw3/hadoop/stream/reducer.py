#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""Hadoop Streaming reducer.

Input:  event_type \t count,amount_cents   (may already be pre-aggregated by
        combiner.py - the reducer must therefore accept aggregated values too)
Output: one line per event type:
        event_type \t events_count \t sum_amount

Amounts are kept as integer cents all the way through the job, so the final
sum is exact (no float drift over 10M rows); only the last step formats it.

The coding line is required: the interpreter in apache/hadoop:3.4.1 is Python 2.7,
which refuses a source file containing a non-ASCII byte without a declared encoding.
"""
import sys

VALID_TYPES = ("view", "click", "add_to_cart", "purchase", "refund")


def counter(group, name, amount):
    sys.stderr.write("reporter:counter:%s,%s,%d\n" % (group, name, amount))


def fmt_amount(cents):
    return "%d.%02d" % (cents // 100, cents % 100)


def main():
    aggregates = {}
    for line in sys.stdin:
        line = line.rstrip("\r\n")
        if not line or "\t" not in line:
            counter("DataQuality", "ReducerSkippedLines", 1)
            continue
        key, value = line.split("\t", 1)
        parts = value.split(",")
        if len(parts) != 2 or key not in VALID_TYPES:
            counter("DataQuality", "ReducerSkippedLines", 1)
            continue
        try:
            count, cents = int(parts[0]), int(parts[1])
        except ValueError:
            counter("DataQuality", "ReducerSkippedLines", 1)
            continue
        current = aggregates.get(key, (0, 0))
        aggregates[key] = (current[0] + count, current[1] + cents)

    for key in sorted(aggregates):
        count, cents = aggregates[key]
        sys.stdout.write("%s\t%d\t%s\n" % (key, count, fmt_amount(cents)))

    counter("DataQuality", "ReducerOutputRecords", len(aggregates))


if __name__ == "__main__":
    main()
