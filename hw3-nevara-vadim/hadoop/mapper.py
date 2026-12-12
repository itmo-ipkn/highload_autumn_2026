import re
import sys
from datetime import datetime

EVENT_TYPES = {"view", "click", "add_to_cart", "purchase", "refund"}
PRICE = re.compile(r"[0-9]+\.[0-9]{2}")


def parse(line):
    event, user, kind, timestamp, amount = line.rstrip("\r\n").split(",")
    if not event.strip() or int(user) < 1 or kind not in EVENT_TYPES:
        raise ValueError("invalid event")
    datetime.fromisoformat(timestamp)
    if not PRICE.fullmatch(amount):
        raise ValueError("invalid amount")
    return kind, int(amount.replace(".", ""))


for line in sys.stdin:
    try:
        kind, cents = parse(line)
    except ValueError:
        print("reporter:counter:Events,BadRows,1", file=sys.stderr)
        continue
    print(f"{kind}\t1\t{cents}")
