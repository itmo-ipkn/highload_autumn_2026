#!/usr/bin/env python3

import sys


def parse_value(value: str) -> tuple[int, float] | None:
    try:
        count_s, amount_s = value.split(",")
        return int(count_s), float(amount_s)
    except ValueError:
        return None


def main() -> None:
    current_type: str | None = None
    count = 0
    total = 0.0
    for line in sys.stdin:
        line = line.rstrip("\n")
        if not line or "\t" not in line:
            continue
        key, value = line.split("\t", 1)
        parsed = parse_value(value)
        if parsed is None:
            continue
        c, a = parsed
        if current_type is None:
            current_type = key
        elif key != current_type:
            sys.stdout.write(f"{current_type}\t{count},{total:.2f}\n")
            current_type = key
            count = 0
            total = 0.0
        count += c
        total += a
    if current_type is not None:
        sys.stdout.write(f"{current_type}\t{count},{total:.2f}\n")


if __name__ == "__main__":
    main()
