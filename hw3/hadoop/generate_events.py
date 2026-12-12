import argparse
import random
from datetime import datetime, timedelta
from pathlib import Path


EVENT_TYPES = ("view", "click", "add_to_cart", "purchase", "refund")
START = datetime(2026, 1, 1)


def generate(path: Path, minimum_size: int) -> None:
    rng = random.Random(42)
    timestamps = [
        (START + timedelta(seconds=second)).isoformat() + "Z"
        for second in range(86400)
    ]
    written = 0
    event_id = 0

    with path.open("wb") as file:
        while written < minimum_size:
            event_id += 1
            if event_id % 10000 == 0:
                row = f"{event_id},broken\n"
            else:
                user_id = rng.randint(1, 100000)
                event_type = rng.choice(EVENT_TYPES)
                timestamp = timestamps[event_id % len(timestamps)]
                cents = rng.randint(1, 50000) if event_type in EVENT_TYPES[2:] else 0
                if event_type == "refund":
                    cents = -cents
                units, fraction = divmod(abs(cents), 100)
                sign = "-" if cents < 0 else ""
                row = f"{event_id},{user_id},{event_type},{timestamp},{sign}{units}.{fraction:02d}\n"
            written += file.write(row.encode("ascii"))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Generate the HDFS events CSV")
    parser.add_argument("output", type=Path)
    parser.add_argument("--mib", type=int, default=210)
    args = parser.parse_args()
    if args.mib <= 0:
        parser.error("--mib must be positive")
    generate(args.output, args.mib * 1024**2)
