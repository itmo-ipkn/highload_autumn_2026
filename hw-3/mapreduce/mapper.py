#!/usr/bin/env python

import csv
import sys
from datetime import datetime
from decimal import Decimal, InvalidOperation


EVENT_TYPES = {"view", "click", "add_to_cart", "purchase", "refund"}
HEADER = ["event_id", "user_id", "type", "produced_at", "amount"]


def malformed():
    sys.stderr.write("reporter:counter:EventData,MalformedRows,1\n")


for line in sys.stdin:
    try:
        row = next(csv.reader([line]))
        if row == HEADER:
            continue
        if len(row) != 5:
            raise ValueError("expected five columns")

        int(row[0])
        int(row[1])
        if row[2] not in EVENT_TYPES:
            raise ValueError("unknown event type")
        datetime.strptime(row[3], "%Y-%m-%dT%H:%M:%S+00:00")
        amount = Decimal(row[4])
        if not amount.is_finite():
            raise ValueError("amount must be finite")
    except (csv.Error, InvalidOperation, StopIteration, ValueError):
        malformed()
        continue

    sys.stdout.write("%s\t1\t%s\n" % (row[2], amount))
