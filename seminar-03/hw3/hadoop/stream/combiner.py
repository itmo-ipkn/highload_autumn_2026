#!/usr/bin/env python
"""Hadoop Streaming combiner (map-side reducer).

Input:  event_type \t count,amount_cents   (produced by mapper.py)
Output: event_type \t count,amount_cents   (one aggregated row per key)

The combiner runs per map task, on each spill of the in-memory sorted buffer
(see mapreduce.task.io.sort.mb / spill.percent in mapred-site.xml). It is
associative and commutative: summing counts and cents is safe to apply twice.
"""
import sys


def counter(group, name, amount):
    sys.stderr.write("reporter:counter:%s,%s,%d\n" % (group, name, amount))


def main():
    current_key = None
    count = 0
    cents = 0
    for line in sys.stdin:
        line = line.rstrip("\r\n")
        if not line:
            continue
        if "\t" not in line:
            # Not a well-formed pair: pass it through so nothing is lost.
            sys.stdout.write(line + "\n")
            continue
        key, value = line.split("\t", 1)
        parts = value.split(",")
        if len(parts) != 2:
            sys.stdout.write(line + "\n")
            continue
        c, a = int(parts[0]), int(parts[1])
        if key != current_key:
            if current_key is not None:
                sys.stdout.write("%s\t%d,%d\n" % (current_key, count, cents))
                counter("DataQuality", "CombinerEmittedKeys", 1)
            current_key = key
            count = 0
            cents = 0
        count += c
        cents += a
    if current_key is not None:
        sys.stdout.write("%s\t%d,%d\n" % (current_key, count, cents))
        counter("DataQuality", "CombinerEmittedKeys", 1)


if __name__ == "__main__":
    main()
