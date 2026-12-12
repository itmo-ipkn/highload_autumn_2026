#!/usr/bin/env python3
"""Генератор events.csv размером SIZE_MB (по умолчанию 250 МБ).

Поля: event_id, user_id, type, produced_at, amount.
Типы с неравномерными весами, amount — логнормальное распределение
(для view/click = 0). С вероятностью BAD_ROWS_PCT% после строки
добавляется «битая» строка — она попадёт в пользовательский Counter MR-задачи.

Чистый stdlib: работает без numpy (последний под эмуляцией ставить сложно).
"""
import os
import random
import sys
import time
from datetime import datetime, timedelta

TARGET_MB = float(os.environ.get("SIZE_MB", "250"))
BAD_PCT = float(os.environ.get("BAD_ROWS_PCT", "0.05"))
TARGET_BYTES = int(TARGET_MB * 1024 * 1024)

TYPES = ["view", "click", "add_to_cart", "purchase", "refund"]
WEIGHTS = [40, 30, 15, 10, 5]          # неравномерные веса

START = datetime(2026, 9, 1)
SPAN_SECONDS = 90 * 24 * 3600          # 3 месяца


def main(out_path: str) -> None:
    rng = random.Random(42)
    written = 0
    event_no = 1
    chunk = 50_000
    t0 = time.perf_counter()

    with open(out_path, "w", newline="") as f:
        while written < TARGET_BYTES:
            lines = []
            for _ in range(chunk):
                idx = event_no
                event_no += 1
                uid = rng.randint(1, 100_000)
                etype = rng.choices(TYPES, weights=WEIGHTS, k=1)[0]
                ts = START + timedelta(seconds=rng.randrange(SPAN_SECONDS))
                amount = 0.00 if etype in ("view", "click") else \
                    min(10000.00, round(2.72 ** rng.gauss(3.5, 1.0), 2))
                lines.append(
                    f"evt-{idx:010d},{uid},{etype},"
                    f"{ts.strftime('%Y-%m-%d %H:%M:%S')},{amount:.2f}\n"
                )
                if rng.random() < BAD_PCT / 100.0:
                    lines.append(
                        f"evt-{idx:010d},bad,corrupt,not-a-date,nan\n"
                    )
            text = "".join(lines)
            f.write(text)
            written += len(text.encode("utf-8"))

    size_mb = os.path.getsize(out_path) / 1024 / 1024
    print(f"generated {event_no - 1} rows -> {out_path}: {size_mb:.1f} MB "
          f"in {time.perf_counter() - t0:.1f}s", flush=True)


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "/tmp/events.csv")
