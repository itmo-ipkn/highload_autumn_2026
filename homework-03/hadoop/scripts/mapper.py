import sys
from datetime import datetime
from decimal import Decimal, InvalidOperation

EVENT_TYPES = {"view", "click", "add_to_cart", "purchase", "refund"}

for raw_line in sys.stdin:
    line = raw_line.strip()
    if line == "event_id,user_id,type,produced_at,amount":
        continue
    try:
        fields = line.split(",")
        if len(fields) != 5:
            raise ValueError("wrong field count")
        event_id, user_id, event_type, produced_at, amount = fields
        if int(event_id) <= 0 or int(user_id) <= 0:
            raise ValueError("invalid identifier")
        if event_type not in EVENT_TYPES:
            raise ValueError("unknown event type")
        datetime.strptime(produced_at, "%Y-%m-%dT%H:%M:%SZ")
        decimal_amount = Decimal(amount)
        if not decimal_amount.is_finite() or decimal_amount < 0:
            raise ValueError("invalid amount")
    except (ValueError, InvalidOperation):
        sys.stderr.write("reporter:counter:EventQuality,MalformedRows,1\n")
        continue
    sys.stdout.write("%s\t1\t%s\n" % (event_type, amount))
