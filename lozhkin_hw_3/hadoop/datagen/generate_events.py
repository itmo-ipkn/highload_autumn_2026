#!/usr/bin/env python3
"""Генератор events.csv размером SIZE_MB (по умолчанию 250 МБ).

Поля: event_id, user_id, type, produced_at, amount.
Типы с неравномерными весами, amount — логнормальное распределение
(для view/click = 0). С вероятностью BAD_ROWS_PCT% после строки
добавляется «битая» строка — она попадёт в пользовательский Counter MR-задачи.
"""
import os
import sys
import time

import numpy as np

TARGET_MB = float(os.environ.get("SIZE_MB", "250"))
BAD_PCT = float(os.environ.get("BAD_ROWS_PCT", "0.05"))
TARGET_BYTES = int(TARGET_MB * 1024 * 1024)

TYPES = ["view", "click", "add_to_cart", "purchase", "refund"]
WEIGHTS = [40, 30, 15, 10, 5]          # неравномерные веса
TYPE_P = [w / sum(WEIGHTS) for w in WEIGHTS]

START = np.datetime64("2026-09-01T00:00:00")
SPAN_SECONDS = 90 * 24 * 3600          # 3 месяца


def main(out_path: str) -> None:
    rng = np.random.default_rng(42)
    written = 0
    event_no = 1
    chunk = 200_000
    t0 = time.perf_counter()

    with open(out_path, "w", newline="") as f:
        while written < TARGET_BYTES:
            idx = np.arange(event_no, event_no + chunk)
            uids = rng.integers(1, 100_001, size=chunk)
            tpos = rng.choice(len(TYPES), size=chunk, p=TYPE_P)
            ts = START + rng.integers(0, SPAN_SECONDS, size=chunk).astype("timedelta64[s]")
            ts_str = ts.astype(str)
            logn = np.exp(rng.normal(3.5, 1.0, size=chunk))
            amounts = np.where(tpos <= 1, 0.0, np.round(logn, 2))  # view/click -> 0.00
            bad = rng.random(chunk) < BAD_PCT / 100.0

            lines = []
            for i in range(chunk):
                lines.append(
                    f"evt-{int(idx[i]):010d},{int(uids[i])},{TYPES[tpos[i]]},"
                    f"{ts_str[i]},{amounts[i]:.2f}\n"
                )
                if bad[i]:
                    lines.append(
                        f"evt-{int(idx[i]):010d},bad,corrupt,not-a-date,nan\n"
                    )
            text = "".join(lines)
            f.write(text)
            written += len(text.encode("utf-8"))
            event_no += chunk

    size_mb = os.path.getsize(out_path) / 1024 / 1024
    print(f"generated {event_no - 1} rows -> {out_path}: {size_mb:.1f} MB "
          f"in {time.perf_counter() - t0:.1f}s", flush=True)


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "/tmp/events.csv")
