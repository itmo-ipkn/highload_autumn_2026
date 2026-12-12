#!/usr/bin/env python3
"""Генератор CSV с событиями для части 1 (HDFS + MapReduce).

Формат строки: event_id,user_id,type,produced_at,amount
Пишет, пока файл не достигнет --target-mb. Детерминирован: один --seed → одинаковый файл
(важно для сравнения прогонов с combiner и без).

Часть строк намеренно битая (--bad-rate): без 5 полей, с нечисловым amount,
с невалидной датой. MapReduce обязан их пропускать и считать в Counter.
"""

import argparse
import random
import sys
from datetime import datetime, timedelta

# типы событий и веса (веса — чтобы распределение было неравномерным, как в жизни)
EVENT_TYPES = [
    ("view", 55),
    ("click", 25),
    ("add_to_cart", 10),
    ("purchase", 7),
    ("refund", 2),
    ("login", 1),
]

USERS = 100_000
BAD_KINDS = 4  # сколько вариантов порчи строки умеем делать


def build_line(rnd, event_id, ts, etype, user_id, cents):
    return f"{event_id},{user_id},{etype},{ts:%Y-%m-%dT%H:%M:%S},{cents // 100}.{cents % 100:02d}\n"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True, help="куда писать CSV")
    ap.add_argument("--target-mb", type=float, default=210, help="целевой размер файла")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--days", type=int, default=90, help="за сколько дней разбросать produced_at")
    ap.add_argument("--bad-rate", type=float, default=0.002, help="доля битых строк")
    args = ap.parse_args()

    rnd = random.Random(args.seed)
    target_bytes = int(args.target_mb * 1024 * 1024)
    types = [t for t, _ in EVENT_TYPES]
    weights = [w for _, w in EVENT_TYPES]
    start = datetime(2026, 9, 1)
    span_seconds = args.days * 86400
    # логнормальное распределение суммы: медиана ~30, хвост до тысяч
    mu, sigma = 3.4, 0.9

    written = 0
    rows = 0
    bad = 0
    event_id = 0

    with open(args.out, "w", encoding="utf-8", newline="\n") as f:
        while written < target_bytes:
            event_id += 1
            rows += 1
            user_id = rnd.randint(1, USERS)
            etype = rnd.choices(types, weights)[0]
            ts = start + timedelta(seconds=rnd.randrange(span_seconds))

            if etype in ("purchase", "refund"):
                cents = int(round(rnd.lognormvariate(mu, sigma) * 100))
            else:
                cents = 0  # просмотры и клики денег не приносят

            if rnd.random() < args.bad_rate:
                bad += 1
                kind = rnd.randrange(BAD_KINDS)
                if kind == 0:  # не хватает поля
                    line = f"{event_id},{user_id},{etype},{ts:%Y-%m-%dT%H:%M:%S}\n"
                elif kind == 1:  # amount не число
                    line = f"{event_id},{user_id},{etype},{ts:%Y-%m-%dT%H:%M:%S},N/A\n"
                elif kind == 2:  # невозможная дата
                    line = f"{event_id},{user_id},{etype},2026-13-45T99:99:99,{cents // 100}.{cents % 100:02d}\n"
                else:  # пустая строка
                    line = "\n"
            else:
                line = build_line(rnd, event_id, ts, etype, user_id, cents)

            f.write(line)
            written += len(line)  # файл ASCII, символов == байт

    size_mb = written / 1024 / 1024
    print(
        f"готово: {args.out}\n"
        f"  строк: {rows}\n"
        f"  битых: {bad} ({bad / rows:.2%})\n"
        f"  размер: {size_mb:.1f} МиБ ({written} байт)\n"
        f"  seed: {args.seed}, дней: {args.days}",
        file=sys.stderr,
    )


if __name__ == "__main__":
    main()
