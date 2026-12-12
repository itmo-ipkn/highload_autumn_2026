#!/usr/bin/env python3
"""Mapper части 1: CSV-строка -> (тип события, "1\\t<копейки>").

Ключ — event_type, значение — количество и сумма, чтобы reducer мог складывать
частичные результаты (и, значит, годился на роль combiner'а).

Битые строки не роняют job: инкремент Counter через stderr (протокол Streaming).
"""

import sys
from datetime import datetime

VALID_TYPES = {"view", "click", "add_to_cart", "purchase", "refund", "login"}
BAD_LINE_COUNTER = "reporter:counter:etl,bad_lines,1"


def main():
    for line in sys.stdin:
        fields = line.rstrip("\n").split(",")
        if len(fields) != 5:
            sys.stderr.write(BAD_LINE_COUNTER + "\n")
            continue

        event_id, user_id, event_type, produced_at, amount = fields
        try:
            int(event_id)
            if int(user_id) < 1:
                raise ValueError("user_id < 1")
            if event_type not in VALID_TYPES:
                raise ValueError("unknown type")
            datetime.strptime(produced_at, "%Y-%m-%dT%H:%M:%S")
            cents = int(round(float(amount) * 100))
            if cents < 0:
                raise ValueError("negative amount")
        except (ValueError, TypeError):
            sys.stderr.write(BAD_LINE_COUNTER + "\n")
            continue

        print(f"{event_type}\t1\t{cents}")


if __name__ == "__main__":
    main()
