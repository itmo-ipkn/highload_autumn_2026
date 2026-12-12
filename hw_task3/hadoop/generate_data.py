import csv
import random
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4


TARGET_SIZE = 210 * 1024 * 1024
EVENT_TYPES = ["page_view", "add_to_cart", "purchase"]
START_DATE = datetime(2026, 9, 1, tzinfo=timezone.utc)

output = Path(sys.argv[1])
output.parent.mkdir(parents=True, exist_ok=True)

random.seed(42)

rows = 0
broken_rows = 0

with output.open("w", encoding="utf-8", newline="") as file:
    writer = csv.writer(file, lineterminator="\n")

    while file.tell() < TARGET_SIZE:
        if random.random() < 0.001:
            writer.writerow(["invalid", "broken"])
            broken_rows += 1
        else:
            event_type = random.choice(EVENT_TYPES)

            produced_at = START_DATE + timedelta(
                seconds=random.randint(0, 90 * 86400)
            )

            amount = (
                random.randint(100, 100000) / 100
                if event_type == "purchase"
                else 0
            )

            writer.writerow([
                str(uuid4()),
                random.randint(1, 100000),
                event_type,
                produced_at.isoformat(),
                f"{amount:.2f}",
            ])

        rows += 1

print(f"File: {output}")
print(f"Size: {output.stat().st_size / 1024**2:.2f} MiB")
print(f"Total rows: {rows}")
print(f"Broken rows: {broken_rows}")