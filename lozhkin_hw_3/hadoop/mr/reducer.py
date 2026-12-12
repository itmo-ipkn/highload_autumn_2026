#!/usr/bin/env python3
"""Streaming reducer: суммирует (type, count, sum_amount).

Принимает как пары mapper'а (type\tamount), так и строки после combiner
(type\tcount\tsum). Итог: количество событий и суммарный amount по типам."""
import sys
from collections import defaultdict

counts = defaultdict(int)
sums = defaultdict(float)

for line in sys.stdin:
    parts = line.rstrip("\n").split("\t")
    if len(parts) == 3:
        etype, cnt, total = parts
        counts[etype] += int(cnt)
        sums[etype] += float(total)
    elif len(parts) == 2:
        etype, amount = parts
        counts[etype] += 1
        sums[etype] += float(amount)

for etype in sorted(counts):
    sys.stdout.write(f"{etype}\t{counts[etype]}\t{sums[etype]:.2f}\n")
