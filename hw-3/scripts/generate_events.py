#!/usr/bin/env python3

import argparse
import csv
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", default="data/events.csv")
    parser.add_argument("--size-mib", type=int, default=220)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    if args.size_mib < 200:
        parser.error("--size-mib must be at least 200")

    random.seed(args.seed)
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    target_size = args.size_mib * 1024 * 1024

    event_types = ["view", "click", "add_to_cart", "purchase", "refund"]
    weights = [0.50, 0.25, 0.12, 0.08, 0.05]
    start_time = datetime(2026, 9, 1, tzinfo=timezone.utc)
    period_seconds = 90 * 24 * 60 * 60
    event_id = 1

    with output.open("w", newline="", encoding="utf-8", buffering=1024 * 1024) as file:
        writer = csv.writer(file)
        writer.writerow(["event_id", "user_id", "type", "produced_at", "amount"])

        while file.tell() < target_size:
            event_type = random.choices(event_types, weights=weights, k=1)[0]
            user_id = random.randint(1, 100_000)
            produced_at = start_time + timedelta(
                seconds=random.randint(0, period_seconds - 1)
            )
            amount = (
                "0.00"
                if event_type in {"view", "click"}
                else f"{random.lognormvariate(3, 1):.2f}"
            )
            writer.writerow(
                [event_id, user_id, event_type, produced_at.isoformat(), amount]
            )
            event_id += 1

    print(f"Created: {output}")
    print(f"Events: {event_id - 1}")
    print(f"Size: {output.stat().st_size} bytes")


if __name__ == "__main__":
    main()
