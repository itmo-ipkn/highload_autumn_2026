import csv
import re
import sys
from datetime import datetime


TYPES = {"view", "click", "add_to_cart", "purchase", "refund"}
AMOUNT = re.compile(r"-?\d+\.\d{2}\Z")


def parse(line):
    fields = next(csv.reader([line], strict=True))

    if len(fields) != 5:
        raise ValueError("field count")

    event_id, user_id, event_type, produced_at, amount = fields

    if int(event_id) <= 0 or int(user_id) <= 0 or event_type not in TYPES:
        raise ValueError("event fields")

    datetime.strptime(produced_at, "%Y-%m-%dT%H:%M:%SZ")

    if not AMOUNT.fullmatch(amount):
        raise ValueError("amount")

    sign = -1 if amount.startswith("-") else 1
    whole, fraction = amount.lstrip("-").split(".")
    cents = sign * (int(whole) * 100 + int(fraction))

    return event_type, cents


def main(source, target, errors):
    for line in source:
        try:
            event_type, cents = parse(line)
        except (ValueError, csv.Error, OverflowError):
            errors.write("reporter:counter:Events,BadRows,1\n")
            continue

        target.write(f"{event_type}\t1\t{cents}\n")


if __name__ == "__main__":
    main(sys.stdin, sys.stdout, sys.stderr)
