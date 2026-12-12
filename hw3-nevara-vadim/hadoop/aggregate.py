"""Combiner and reducer both add counts and amounts in integer cents."""

import sys
from itertools import groupby

rows = (line.split("\t") for line in sys.stdin)
for kind, events in groupby(rows, key=lambda row: row[0]):
    total_count = 0
    total_cents = 0
    for _, count, cents in events:
        total_count += int(count)
        total_cents += int(cents)
    print(f"{kind}\t{total_count}\t{total_cents}")
