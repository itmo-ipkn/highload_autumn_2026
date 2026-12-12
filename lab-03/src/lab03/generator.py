import argparse
import random
from collections.abc import Iterator
from datetime import datetime, timedelta
from pathlib import Path

EVENT_TYPES: tuple[str, ...] = ("view", "click", "add_to_cart", "purchase", "refund")
EVENT_TYPE_WEIGHTS: tuple[float, ...] = (0.45, 0.30, 0.12, 0.08, 0.05)
ZERO_AMOUNT_TYPES: frozenset[str] = frozenset({"view", "click"})

N_USERS = 100_000
PERIOD_START = datetime(2026, 9, 1, 0, 0, 0)
PERIOD_SPAN_SECONDS = 91 * 24 * 3600

LOGNORMAL_MU = 3.0
LOGNORMAL_SIGMA = 1.0
MAX_AMOUNT = 99_999.99

DEFAULT_SIZE_MB = 220
DEFAULT_SEED = 42
DEFAULT_CORRUPT_RATE = 0.001


def _make_line(rng: random.Random, event_id: int) -> str:
    user_id = rng.randint(1, N_USERS)
    event_type = rng.choices(EVENT_TYPES, weights=EVENT_TYPE_WEIGHTS, k=1)[0]
    produced_at = PERIOD_START + timedelta(seconds=rng.randint(0, PERIOD_SPAN_SECONDS))
    if event_type in ZERO_AMOUNT_TYPES:
        amount = 0.0
    else:
        amount = min(rng.lognormvariate(LOGNORMAL_MU, LOGNORMAL_SIGMA), MAX_AMOUNT)
    timestamp = produced_at.isoformat(sep="T", timespec="seconds")
    return f"{event_id},{user_id},{event_type},{timestamp},{amount:.2f}"


def _corrupt(rng: random.Random, valid: str) -> str:
    fields = valid.split(",")
    kind = rng.randrange(5)
    if kind == 0:  # too few fields
        return ",".join(fields[:3])
    if kind == 1:  # non-integer user_id
        fields[1] = "not_a_number"
    elif kind == 2:  # unknown event type
        fields[2] = "teleport"
    elif kind == 3:  # malformed timestamp
        fields[3] = "2026-13-45T99:99:99"
    else:  # negative / non-finite / non-numeric amount
        fields[4] = rng.choice(["-12.50", "NaN", "oops"])
    return ",".join(fields)


def generate_rows(
    count: int, rng: random.Random, corrupt_rate: float = 0.0
) -> Iterator[str]:
    for event_id in range(1, count + 1):
        line = _make_line(rng, event_id)
        if rng.random() < corrupt_rate:
            line = _corrupt(rng, line)
        yield line


def write_dataset(
    path: Path,
    size_mb: float = DEFAULT_SIZE_MB,
    seed: int = DEFAULT_SEED,
    corrupt_rate: float = DEFAULT_CORRUPT_RATE,
) -> tuple[int, int]:
    target_bytes = int(size_mb * 1024 * 1024)
    rng = random.Random(seed)
    written_bytes = 0
    lines_written = 0
    event_id = 0
    with path.open("w", encoding="utf-8", newline="\n") as fh:
        while written_bytes < target_bytes:
            chunk: list[str] = []
            chunk_bytes = 0
            while chunk_bytes < 1024 * 1024:
                event_id += 1
                line = _make_line(rng, event_id) + "\n"
                if rng.random() < corrupt_rate:
                    line = _corrupt(rng, line.rstrip("\n")) + "\n"
                chunk.append(line)
                chunk_bytes += len(line.encode("utf-8"))
            text = "".join(chunk)
            fh.write(text)
            written_bytes += chunk_bytes
            lines_written += len(chunk)
    return written_bytes, lines_written


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--output", type=Path, default=Path("data/events.csv"), help="output file path"
    )
    parser.add_argument(
        "--size-mb",
        type=float,
        default=DEFAULT_SIZE_MB,
        help=f"target file size in MiB (>= 200 required by P1-3), default {DEFAULT_SIZE_MB}",
    )
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED, help="RNG seed")
    parser.add_argument(
        "--corrupt-rate",
        type=float,
        default=DEFAULT_CORRUPT_RATE,
        help="fraction of deliberately corrupted lines (P1-6), default 0.001",
    )
    args = parser.parse_args()

    args.output.parent.mkdir(parents=True, exist_ok=True)
    written_bytes, lines_written = write_dataset(
        args.output,
        size_mb=args.size_mb,
        seed=args.seed,
        corrupt_rate=args.corrupt_rate,
    )
    print(
        f"wrote {lines_written} lines ({written_bytes / (1024 * 1024):.1f} MiB) "
        f"to {args.output}"
    )


if __name__ == "__main__":
    main()
