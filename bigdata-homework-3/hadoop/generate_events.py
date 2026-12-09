import argparse
from bisect import bisect
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from itertools import accumulate
from pathlib import Path
from random import Random
from uuid import UUID


DEFAULT_SEED = "netinventory-rack-rental-24"
START = datetime(2026, 9, 1, tzinfo=timezone.utc)
END = datetime(2026, 12, 1, tzinfo=timezone.utc)
PEAK_START = datetime(2026, 11, 23, tzinfo=timezone.utc)
PEAK_END = datetime(2026, 11, 28, tzinfo=timezone.utc)
CATALOG = (
    ("MT-ROUTER-017", 85000),
    ("HPE-DL380-G10-008", 640000),
    ("MT-SWITCH-024", 125000),
    ("APC-ONLINE-012", 210000),
)
EVENT_TYPES = ("view", "click", "add_to_cart", "purchase", "refund")
EVENT_WEIGHTS = (55, 24, 13, 7, 1)
EXPORT_ERRORS = ((1, ""), (4, "нет данных"), (3, "2026/11/25"), (5, ""))


def hourly_weights():
    hours = (START + timedelta(hours=index) for index in range((END - START).days * 24))
    weights = []
    for instant in hours:
        weight = 10 if instant.weekday() < 5 else 2
        if not 8 <= instant.hour < 18:
            weight = max(1, weight // 5)
        if PEAK_START <= instant < PEAK_END:
            weight *= 4
        weights.append(weight)
    return tuple(accumulate(weights))


def format_amount(cents):
    rubles, kopecks = divmod(abs(cents), 100)
    sign = "-" if cents < 0 else ""
    return f"{sign}{rubles}.{kopecks:02d}"


def make_row(rng, hours, index):
    event_type = rng.choices(EVENT_TYPES, weights=EVENT_WEIGHTS, k=1)[0]
    asset_tag, daily_rate = rng.choice(CATALOG)
    user_id = str(rng.randint(1, 100_000))
    hour = bisect(hours, rng.randrange(hours[-1]))
    moment = START + timedelta(hours=hour, seconds=rng.randrange(3600))
    produced_at = moment.isoformat(timespec="seconds").replace("+00:00", "Z")
    cents = 0
    if event_type in {"add_to_cart", "purchase", "refund"}:
        cents = daily_rate * rng.randint(1, 3)
        if rng.randrange(50) == 0:
            cents += sum(rng.choice(CATALOG)[1] for _ in range(3))
        if event_type == "refund":
            cents = -cents
    fields = [
        str(UUID(int=rng.getrandbits(128), version=4)),
        user_id,
        event_type,
        produced_at,
        format_amount(cents),
        asset_tag,
    ]

    if index % 101 == 0:
        # The warehouse export has one bad field in every 101st row.
        error_index = (index // 101 - 1) % len(EXPORT_ERRORS)
        column, value = EXPORT_ERRORS[error_index]
        fields[column] = value
    return (",".join(fields) + "\n").encode()


def generate(path, size_mib, seed):
    rng = Random(int.from_bytes(sha256(seed.encode()).digest(), "big"))
    hours = hourly_weights()
    minimum = size_mib * 1024 * 1024
    rows = written = 0
    with path.open("wb") as output:
        while written < minimum:
            rows += 1
            row = make_row(rng, hours, rows)
            output.write(row)
            written += len(row)
    return rows, written


def main():
    parser = argparse.ArgumentParser(description="Generate a warehouse export for the HDFS lab.")
    parser.add_argument("output", type=Path)
    parser.add_argument("--size-mib", type=int, default=208)
    parser.add_argument("--seed", default=DEFAULT_SEED)
    args = parser.parse_args()
    if args.size_mib < 1:
        parser.error("--size-mib must be positive")
    rows, size = generate(args.output, args.size_mib, args.seed)
    print(f"{args.output}: {rows} rows, {size} bytes")


if __name__ == "__main__":
    main()
