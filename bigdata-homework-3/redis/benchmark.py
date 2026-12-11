import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier
from time import monotonic, sleep
from uuid import uuid4

from redis import Redis


class Warehouse:
    def __init__(self, connection):
        self.redis = connection
        self.book = connection.register_script(Path(__file__).with_name("booking.lua").read_text())
        self.release = connection.register_script(Path(__file__).with_name("release.lua").read_text())

    def reserve(self, lock, booking, admin, start):
        token = uuid4().hex
        start.wait(timeout=10)
        if not self.redis.set(lock, token, nx=True, px=2000):
            return "busy"
        try:
            return self.book(keys=[lock, booking], args=[token, admin])
        finally:
            self.release(keys=[lock], args=[token])


def keys(round_id):
    item = f"warehouse:MT-ROUTER-017:{round_id}"
    return f"{item}:lock", f"{item}:booking"


def contest(pool, workers, round_id):
    lock, booking = keys(round_id)
    start = Barrier(2)
    return [
        pool.submit(warehouse.reserve, lock, booking, admin, start)
        for warehouse, admin in zip(workers, ("admin-a", "admin-b"))
    ]


def race(workers, rounds):
    run = uuid4().hex
    counts = Counter()
    doubles = empty = 0
    started = monotonic()
    with ThreadPoolExecutor(max_workers=16) as pool:
        contests = [contest(pool, workers, f"{run}:{i}") for i in range(rounds)]
        for pair in contests:
            answers = [result.result() for result in pair]
            counts.update(answers)
            doubles += answers.count("booked") > 1
            empty += "booked" not in answers
    if rounds == 1:
        for admin, answer in zip(("admin-a", "admin-b"), answers):
            print(f"{admin}: {answer}")
        print(f"Stored booking: {workers[0].redis.get(keys(f'{run}:0')[1])}")
    print(f"Rounds: {rounds}  Attempts: {rounds * 2}  Seconds: {monotonic() - started:.2f}")
    print("  ".join(f"{name}: {counts[name]}" for name in ("booked", "busy", "already_booked", "lost_lock")))
    print(f"Double bookings: {doubles}  Rounds without booking: {empty}")
    if doubles or empty:
        raise SystemExit(1)


def expiry(first, second):
    lock, booking = keys(uuid4().hex)
    old, new = uuid4().hex, uuid4().hex
    if not first.redis.set(lock, old, nx=True, px=1200):
        raise RuntimeError("initial lease was not acquired")
    busy = not second.redis.set(lock, new, nx=True, px=5000)
    print(f"Second admin blocked before TTL: {busy}")
    deadline = monotonic() + 4
    while monotonic() < deadline:
        if second.redis.set(lock, new, nx=True, px=5000):
            break
        sleep(0.04)
    else:
        raise RuntimeError("expired lease remained unavailable")
    old_release = first.release(keys=[lock], args=[old])
    still_owned = second.redis.get(lock) == new
    booking_result = second.book(keys=[lock, booking], args=[new, "admin-b"])
    new_release = second.release(keys=[lock], args=[new])
    print("Second admin acquired lock after TTL: True")
    print(f"Stale owner's release: {old_release}  New lock intact: {still_owned}")
    print(f"Second admin reservation: {booking_result}  Release: {new_release}")
    if not (busy and old_release == 0 and still_owned and booking_result == "booked" and new_release == 1):
        raise SystemExit(1)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("race", "load", "expiry"))
    parser.add_argument("--rounds", type=int, default=2500)
    args = parser.parse_args()
    if args.rounds < 1:
        parser.error("--rounds must be positive")
    with Redis(host="redis", decode_responses=True, socket_timeout=5) as first, \
         Redis(host="redis", decode_responses=True, socket_timeout=5) as second:
        workers = (Warehouse(first), Warehouse(second))
        if args.mode == "expiry":
            expiry(*workers)
        else:
            race(workers, 1 if args.mode == "race" else args.rounds)


if __name__ == "__main__":
    main()
