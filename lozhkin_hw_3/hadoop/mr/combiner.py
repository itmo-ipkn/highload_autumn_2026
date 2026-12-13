#!/usr/bin/env python3
"""Streaming combiner: агрегирует вывод mapper'а на стороне задачи map.

Выход: type\tcount\tsum_amount — вместо миллионов пар уходит лишь
несколько строк на каждую map-задачу."""
import sys
from collections import defaultdict

counts = defaultdict(int)
sums = defaultdict(float)

for line in sys.stdin:
    parts = line.rstrip("\n").split("\t")
    if len(parts) != 2:
        continue
    etype, amount = parts
    counts[etype] += 1
    sums[etype] += float(amount)

for etype in sorted(counts):
    sys.stdout.write(f"{etype}\t{counts[etype]}\t{sums[etype]:.2f}\n")
