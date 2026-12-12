import argparse
import random
import string
import sys
from datetime import datetime, timedelta, timezone

EVENT_TYPES = ("click", "view", "purchase")
HEADER = "event_id,user_id,type,produced_at,amount\n"


def rand_event_id(n: int = 16) -> str:
    return "".join(random.choices(string.ascii_lowercase + string.digits, k=n))


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "-o", "--output",
        default="events.csv",
        help="Output CSV path",
    )
    parser.add_argument(
        "--min-mb",
        type=float,
        default=200.0,
        help="Minimum file size in megabytes (default: 200)",
    )
    parser.add_argument("--seed", type=int, default=42, help="RNG seed")
    args = parser.parse_args()

    random.seed(args.seed)
    target_bytes = int(args.min_mb * 1024 * 1024)
    start = datetime(2024, 1, 1, tzinfo=timezone.utc)

    written = 0
    row_idx = 0

    with open(args.output, "w", encoding="utf-8", newline="") as f:
        f.write(HEADER)
        written += len(HEADER.encode("utf-8"))

        while written < target_bytes:
            event_id = rand_event_id()
            user_id = random.randint(1, 500_000)
            etype = random.choice(EVENT_TYPES)
            produced_at = (start + timedelta(seconds=row_idx)).strftime(
                "%Y-%m-%dT%H:%M:%S"
            )
            amount = f"{random.uniform(0.01, 999.99):.2f}"
            line = f"{event_id},{user_id},{etype},{produced_at},{amount}\n"
            f.write(line)
            written += len(line.encode("utf-8"))
            row_idx += 1
        
        f.write("broken,row\n")
        f.write("broken,row\n")

    size_mb = written / (1024 * 1024)
    print(
        f"Wrote {args.output}: {written} bytes ({size_mb:.2f} MiB), {row_idx} rows",
        file=sys.stderr,
    )
    if written < target_bytes:
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())