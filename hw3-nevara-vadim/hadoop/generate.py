"""Write a reproducible event stream with a malformed row every 100,000 events."""

import sys

TYPES = ("view", "click", "add_to_cart", "purchase", "refund")
EVENTS = 3_000_000


def main():
    write = sys.stdout.write
    for i in range(EVENTS):
        kind = TYPES[i % len(TYPES)]
        user = (i * 7919) % 100_000 + 1
        timestamp = f"2026-03-{i % 28 + 1:02d}T{i % 24:02d}:{i % 60:02d}:00Z"
        cents = 0 if kind in ("view", "click") else (i * 37) % 100_000 + 1
        write(f"evt-{i:028d},{user},{kind},{timestamp},{cents // 100}.{cents % 100:02d}\n")
        if (i + 1) % 100_000 == 0:
            write("broken,row\n")


if __name__ == "__main__":
    main()
