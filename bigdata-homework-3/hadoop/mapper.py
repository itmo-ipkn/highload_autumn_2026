from collections import Counter
import csv
from datetime import datetime
import re
import sys


EVENT_TYPES = {"view", "click", "add_to_cart", "purchase", "refund"}
AMOUNT = re.compile(r"-?[0-9]{1,10}\.[0-9]{2}")
USER_ID = re.compile(r"[1-9][0-9]{0,19}")


def parse(line):
    fields = next(csv.reader((line,), strict=True))
    if len(fields) != 6:
        raise ValueError("Malformed CSV")
    event_id, user_id, kind, produced_at, amount, asset_tag = fields
    if not event_id or kind not in EVENT_TYPES:
        raise ValueError("Invalid event")
    if not USER_ID.fullmatch(user_id):
        raise ValueError("Invalid user ID")
    if not AMOUNT.fullmatch(amount):
        raise ValueError("Invalid amount")
    try:
        timestamp = datetime.fromisoformat(produced_at)
        if timestamp.tzinfo is None:
            raise ValueError
    except ValueError:
        raise ValueError("Invalid timestamp") from None
    if not asset_tag.strip():
        raise ValueError("Missing asset tag")
    return kind, int(amount.replace(".", ""))


def main():
    errors = Counter()
    for line in sys.stdin:
        try:
            kind, cents = parse(line)
        except csv.Error:
            errors["Malformed CSV"] += 1
        except ValueError as error:
            errors[str(error)] += 1
        else:
            print(f"{kind}\t1\t{cents}")
    if errors:
        print(f"reporter:counter:Warehouse,Invalid rows,{sum(errors.values())}", file=sys.stderr)
        for reason, count in sorted(errors.items()):
            print(f"reporter:counter:Warehouse,{reason},{count}", file=sys.stderr)


if __name__ == "__main__":
    main()
