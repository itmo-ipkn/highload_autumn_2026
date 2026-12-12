import argparse
import csv
import re
import sys
from datetime import datetime
from itertools import groupby
from operator import itemgetter


ID = re.compile(r"[0-9]+")
EVENT_TYPE = re.compile(r"[a-z][a-z0-9_]*")
AMOUNT = re.compile(r"([+-]?)([0-9]{1,10})(?:\.([0-9]{1,2}))?")
TIMESTAMP = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z")


def map_events() -> None:
    bad_rows = 0
    for raw_line in sys.stdin.buffer:
        try:
            line = raw_line.decode("utf-8")
            event_id, user_id, event_type, timestamp, amount = next(
                csv.reader([line], strict=True)
            )
            money = AMOUNT.fullmatch(amount)
            if not (
                ID.fullmatch(event_id)
                and ID.fullmatch(user_id)
                and EVENT_TYPE.fullmatch(event_type)
                and TIMESTAMP.fullmatch(timestamp)
                and money
            ):
                raise ValueError("Invalid event")
            datetime.fromisoformat(timestamp[:-1])
            sign, units, fraction = money.groups()
            cents = int(units) * 100 + int((fraction or "").ljust(2, "0"))
            if sign == "-":
                cents = -cents
        except (csv.Error, ValueError):
            bad_rows += 1
            continue
        print(f"{event_type}\t1\t{cents}")

    if bad_rows:
        print(f"reporter:counter:Events,Bad rows,{bad_rows}", file=sys.stderr)


def aggregate_events(final: bool) -> None:
    rows = (line.rstrip("\n").split("\t") for line in sys.stdin)
    for event_type, group in groupby(rows, key=itemgetter(0)):
        count = 0
        cents = 0
        for _, row_count, row_cents in group:
            count += int(row_count)
            cents += int(row_cents)

        if final:
            units, fraction = divmod(abs(cents), 100)
            sign = "-" if cents < 0 else ""
            print(f"{event_type}\t{count}\t{sign}{units}.{fraction:02d}")
        else:
            print(f"{event_type}\t{count}\t{cents}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("stage", choices=("map", "combine", "reduce"))
    stage = parser.parse_args().stage
    if stage == "map":
        map_events()
    else:
        aggregate_events(final=stage == "reduce")
