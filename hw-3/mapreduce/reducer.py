#!/usr/bin/env python

import sys
from decimal import Decimal


counts = {}
amounts = {}

for line in sys.stdin:
    event_type, count, amount = line.rstrip("\n").split("\t")
    counts[event_type] = counts.get(event_type, 0) + int(count)
    amounts[event_type] = amounts.get(event_type, Decimal("0")) + Decimal(amount)

for event_type in sorted(counts):
    sys.stdout.write(
        "%s\t%d\t%.2f\n" % (event_type, counts[event_type], amounts[event_type])
    )
