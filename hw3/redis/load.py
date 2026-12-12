"""Exercise a Redis leaderboard and compare every score with a local model."""
from concurrent.futures import ThreadPoolExecutor
from random import Random
from time import perf_counter

from redis import Redis

db = Redis(host="redis", decode_responses=True, socket_timeout=5)
KEY = "hw3:leaderboard"
CLIENTS, ROUNDS, BATCH = 8, 100, 50
PLAYERS = 5000


def play(client):
    rng = Random(client)
    best = {}
    timings = []
    for _ in range(ROUNDS):
        with db.pipeline(transaction=False) as pipe:
            for _ in range(BATCH):
                player = f"user:{rng.randrange(PLAYERS):04}"
                score = rng.randint(1, 1000000)
                best[player] = max(score, best.get(player, 0))
                pipe.zadd(KEY, {player: score}, gt=True)
            pipe.zrevrange(KEY, 0, 9, withscores=True)
            start = perf_counter()
            top = pipe.execute()[-1]
            timings.append((perf_counter() - start) * 1000)
            if len(top) != 10 or top != sorted(top, key=lambda x: (x[1], x[0]), reverse=True):
                raise ValueError("Invalid ranking")
    return best, timings


def main():
    db.delete(KEY)
    before = db.info("commandstats")
    start = perf_counter()
    with ThreadPoolExecutor(max_workers=CLIENTS) as pool:
        results = list(pool.map(play, range(CLIENTS)))
    elapsed = perf_counter() - start
    after = db.info("commandstats")
    expected, latency = {}, []
    for scores, times in results:
        latency.extend(times)
        for player, score in scores.items():
            expected[player] = max(score, expected.get(player, 0))
    latency.sort()
    calls = len(latency) * (BATCH + 1)
    print(f"clients={CLIENTS}  batches/client={ROUNDS}  commands/batch={BATCH + 1}")
    print(f"{calls} commands in {elapsed:.3f} s  |  {calls / elapsed:.0f} commands/s")
    for p in (50, 95, 99):
        print(f"pipeline p{p} = {latency[len(latency)*p//100 - 1]:.3f} ms")
    for name in ("zadd", "zrevrange"):
        key = "cmdstat_" + name
        count = after[key]["calls"] - before.get(key, {}).get("calls", 0)
        print(f"INFO commandstats  {name.upper():10} calls={count}")
    actual = db.zrevrange(KEY, 0, -1, withscores=True)
    if actual != sorted(expected.items(), key=lambda x: (x[1], x[0]), reverse=True):
        raise ValueError("Stored scores differ from reference")
    print(f"MATCH: {len(actual)} players verified")
    for rank, (player, score) in enumerate(actual[:10], 1):
        print(f"{rank:2}  {player}  {int(score):6}")


if __name__ == "__main__":
    main()
