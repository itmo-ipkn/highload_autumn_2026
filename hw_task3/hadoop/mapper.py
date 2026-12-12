import csv
import sys
from decimal import Decimal
from datetime import datetime
from uuid import UUID


EVENT_TYPES = {"page_view", "add_to_cart", "purchase"}

for line in sys.stdin:
    try:
        event_id, user_id, event_type, produced_at, amount = (
            next(csv.reader([line], strict=True))
        )

        UUID(event_id)
        int(user_id)
        datetime.fromisoformat(produced_at)

        if event_type not in EVENT_TYPES:
            raise ValueError("Unknown event type")

        amount = Decimal(amount)

        if not amount.is_finite():
            raise ValueError("Invalid amount")

        amount_cents = int(amount * 100)

        print(f"{event_type}\t1\t{amount_cents}")

    except (ValueError, ArithmeticError, csv.Error):
        print(
            "reporter:counter:DataQuality,BrokenRows,1",
            file=sys.stderr,
        )
