#!/usr/bin/env python3

import math
import sys
from datetime import datetime

VALID_EVENT_TYPES = frozenset({"view", "click", "add_to_cart", "purchase", "refund"})

COUNTER_GROUP = "DataQuality"
COUNTER_CORRUPTED_LINES = "corrupted_lines"


def parse_line(line: str) -> tuple[str, float] | None:

    fields = line.rstrip("\n").split(",")
    if len(fields) != 5:
        return None
    event_id, user_id, event_type, produced_at, amount = fields
    if event_type not in VALID_EVENT_TYPES:
        return None
    try:
        int(event_id)
        int(user_id)
    except ValueError:
        return None
    try:
        datetime.fromisoformat(produced_at)
    except ValueError:
        return None
    try:
        value = float(amount)
    except ValueError:
        return None
    if not math.isfinite(value) or value < 0:
        return None
    return event_type, value


def main() -> None:
    corrupted = 0
    for line in sys.stdin:
        parsed = parse_line(line)
        if parsed is None:
            corrupted += 1
            continue
        event_type, amount = parsed
        sys.stdout.write(f"{event_type}\t1,{amount:.2f}\n")
    sys.stderr.write(
        f"reporter:counter:{COUNTER_GROUP},{COUNTER_CORRUPTED_LINES},{corrupted}\n"
    )
    sys.stderr.flush()


if __name__ == "__main__":
    main()
