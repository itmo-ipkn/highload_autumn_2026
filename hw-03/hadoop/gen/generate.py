"""Генератор CSV с событиями: event_id,user_id,type,produced_at,amount (без заголовка).

Часть строк намеренно портится (BROKEN_RATE), чтобы MapReduce-задаче было что считать
в пользовательском счётчике. Генерация детерминирована (SEED), поэтому число битых строк
в логе генератора можно сверить со счётчиком задачи.
"""
import os
import random
import uuid
from datetime import datetime, timedelta, timezone

OUT = os.environ.get("OUT", "/gen/events.csv")
TARGET_BYTES = int(os.environ.get("TARGET_MB", "220")) * 1024 * 1024
BROKEN_RATE = float(os.environ.get("BROKEN_RATE", "0.003"))
SEED = int(os.environ.get("SEED", "42"))

TYPES = ["view", "click", "add_to_cart", "purchase", "refund"]
WEIGHTS = [60, 25, 8, 5, 2]
START = datetime(2026, 9, 1, tzinfo=timezone.utc)
PERIOD_SEC = 91 * 24 * 3600  # сентябрь — ноябрь


def good_row(rng: random.Random) -> list[str]:
    event_type = rng.choices(TYPES, WEIGHTS)[0]
    amount = 0.0 if event_type in ("view", "click") else rng.lognormvariate(3.5, 1.0)
    produced_at = START + timedelta(seconds=rng.randrange(PERIOD_SEC))
    return [
        str(uuid.UUID(int=rng.getrandbits(128), version=4)),
        str(rng.randint(1, 100_000)),
        event_type,
        produced_at.strftime("%Y-%m-%dT%H:%M:%SZ"),
        f"{amount:.2f}",
    ]


def broken_row(rng: random.Random) -> str:
    row = good_row(rng)
    kind = rng.randrange(4)
    if kind == 0:  # обрезанная строка: не хватает полей
        return ",".join(row[:3])
    if kind == 1:  # amount не число
        row[4] = "N/A"
    elif kind == 2:  # пустой тип события
        row[2] = ""
    else:  # мусор вместо строки
        return "### corrupted line ###"
    return ",".join(row)


def main() -> None:
    if os.path.exists(OUT) and os.path.getsize(OUT) >= TARGET_BYTES:
        print(f"{OUT} уже существует ({os.path.getsize(OUT) / 2**20:.1f} МБ), генерация пропущена")
        return

    rng = random.Random(SEED)
    written = total = broken = 0
    tmp = OUT + ".tmp"
    with open(tmp, "w", buffering=1 << 20) as f:
        while written < TARGET_BYTES:
            if rng.random() < BROKEN_RATE:
                line = broken_row(rng)
                broken += 1
            else:
                line = ",".join(good_row(rng))
            written += f.write(line + "\n")
            total += 1
    os.replace(tmp, OUT)  # файл появляется под итоговым именем только целиком
    print(f"{OUT}: {written / 2**20:.1f} МБ, строк {total}, из них битых {broken}")


if __name__ == "__main__":
    main()
