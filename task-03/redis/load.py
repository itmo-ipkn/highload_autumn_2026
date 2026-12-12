import argparse
import asyncio
import json
import math
import time


class Redis:
    @classmethod
    async def connect(cls):
        connection = cls()
        connection.reader, connection.writer = await asyncio.wait_for(
            asyncio.open_connection("redis", 6379), timeout=10
        )

        return connection

    async def read(self):
        line = await self.reader.readline()

        if not line.endswith(b"\r\n"):
            raise RuntimeError("Redis connection closed")

        kind, payload = line[:1], line[1:-2]

        if kind == b"+":
            return payload.decode()

        if kind == b"-":
            raise RuntimeError(payload.decode())

        if kind == b":":
            return int(payload)

        if kind == b"$":
            size = int(payload)

            if size == -1:
                return None

            data = await self.reader.readexactly(size + 2)

            if not data.endswith(b"\r\n"):
                raise RuntimeError("Invalid Redis bulk response")

            return data[:-2].decode()

        if kind == b"*":
            return [await self.read() for _ in range(int(payload))]

        raise RuntimeError("Unsupported Redis response")

    async def command(self, *args):
        parts = [str(arg).encode() for arg in args]
        encoded = b"*%d\r\n" % len(parts)
        encoded += b"".join(b"$%d\r\n" % len(part) + part + b"\r\n" for part in parts)
        self.writer.write(encoded)

        await self.writer.drain()

        return await asyncio.wait_for(self.read(), timeout=10)

    async def close(self):
        self.writer.close()
        await self.writer.wait_closed()


def score(user_id):
    return user_id * 7919 % 100000


def percentile(samples, fraction):
    ordered = sorted(samples)

    return ordered[max(0, math.ceil(fraction * len(ordered)) - 1)]


async def run(operations, concurrency):
    control = await Redis.connect()
    key = "homework:leaderboard"
    connections = []

    try:
        await control.command("DEL", key)

        for _ in range(concurrency):
            connections.append(await Redis.connect())

        async def worker(worker_id, connection):
            samples = []

            for index in range(worker_id, operations, concurrency):
                user_id = index % 1000 + 1
                before = time.perf_counter()

                await connection.command("ZADD", key, score(user_id), f"user-{user_id:05d}")

                samples.append((time.perf_counter() - before) * 1000)

                if index % 5 == 0:
                    before = time.perf_counter()

                    await connection.command("ZREVRANGE", key, 0, 9, "WITHSCORES")

                    samples.append((time.perf_counter() - before) * 1000)

            return samples

        started = time.perf_counter()
        batches = await asyncio.gather(
            *(worker(index, connection) for index, connection in enumerate(connections))
        )
        elapsed = time.perf_counter() - started
        samples = [sample for batch in batches for sample in batch]
        cardinality = await control.command("ZCARD", key)
        top = await control.command("ZREVRANGE", key, 0, 9, "WITHSCORES")
        expected = sorted(range(1, 1001), key=score, reverse=True)[:10]
        expected_top = [value for user in expected for value in (f"user-{user:05d}", str(score(user)))]

        if cardinality != 1000 or top != expected_top:
            raise RuntimeError("Leaderboard correctness check failed")

        config = await control.command("CONFIG", "GET", "appendonly", "maxmemory", "maxmemory-policy")
        persistence = await control.command("INFO", "persistence")
        persistence = dict(
            line.split(":", 1) for line in persistence.splitlines() if ":" in line
        )
        result = {
            "write_operations": operations,
            "read_operations": (operations + 4) // 5,
            "measured_operations": len(samples),
            "concurrency": concurrency,
            "elapsed_seconds": round(elapsed, 4),
            "operations_per_second": round(len(samples) / elapsed, 2),
            "p50_ms": round(percentile(samples, 0.50), 3),
            "p95_ms": round(percentile(samples, 0.95), 3),
            "p99_ms": round(percentile(samples, 0.99), 3),
            "errors": 0,
            "members": cardinality,
            "correct_top10": True,
            "top10": list(zip(top[::2], top[1::2])),
            "config": dict(zip(config[::2], config[1::2])),
            "aof_enabled": persistence["aof_enabled"],
            "aof_last_write_status": persistence["aof_last_write_status"],
        }
        print(json.dumps(result, indent=2))
    finally:
        for connection in connections:
            await connection.close()

        await control.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--operations", type=int, default=10000)
    parser.add_argument("--concurrency", type=int, default=10)
    args = parser.parse_args()

    if args.operations < 1000 or not 1 <= args.concurrency <= 100:
        parser.error("Require >=1000 writes and concurrency 1..100")

    asyncio.run(run(args.operations, args.concurrency))
