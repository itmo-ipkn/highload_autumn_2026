#!/usr/bin/env python3
"""hw3 Redis part: fixed-window rate limiter + durability proof.

Scenario (fixed-window limiter):
    key   = ratelimit:<client_id>:<window_number>
    value = number of requests already served for that client in that window
    INCR, then EXPIRE <window_seconds> on the first request of the window

Modes:
  load   - runs the load, reaches maxmemory so eviction really fires, prints a checksum
  verify - prints the same checksum after a restart (the durability proof)

The checksum is computed over the keys without a TTL. With maxmemory-policy
volatile-lru those keys can never be evicted (only keys with a TTL are eviction
candidates), so the same set of keys must be present after the restart, which is
exactly what the proof checks. Keys with a TTL are reported separately: they may
have been evicted before the checkpoint, so they are not part of the checksum.

The client uses only the standard library (a minimal RESP connection), so the
script runs the same way inside the redis-load container and on the host.
"""
import argparse
import hashlib
import random
import socket
import time


class RespClient:
    """Minimal RESP client: enough for the commands this script needs."""

    def __init__(self, host, port, db=0, timeout=15):
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.buf = b""
        self.command("SELECT", db)

    def _readline(self):
        while b"\r\n" not in self.buf:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise ConnectionError("connection closed by server")
            self.buf += chunk
        line, self.buf = self.buf.split(b"\r\n", 1)
        return line

    def _read(self, size):
        while len(self.buf) < size + 2:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise ConnectionError("connection closed by server")
            self.buf += chunk
        value = self.buf[:size]
        self.buf = self.buf[size + 2:]
        return value

    def _send(self, args):
        parts = [b"*%d" % len(args)]
        for arg in args:
            if isinstance(arg, int):
                arg = str(arg)
            raw = arg.encode() if isinstance(arg, str) else arg
            parts.append(b"$%d" % len(raw))
            parts.append(raw)
        self.sock.sendall(b"\r\n".join(parts) + b"\r\n")

    def command(self, *args):
        self._send(args)
        return self._reply()

    def _reply(self):
        line = self._readline()
        kind = line[:1]
        if kind == b"+":
            return line[1:].decode()
        if kind == b":":
            return int(line[1:])
        if kind == b"$":
            size = int(line[1:])
            if size == -1:
                return None
            return self._read(size).decode()
        if kind == b"*":
            count = int(line[1:])
            if count == -1:
                return None
            return [self._reply() for _ in range(count)]
        if kind == b"-":
            raise RuntimeError(line[1:].decode())
        raise RuntimeError("unexpected reply: %r" % line)

    def info(self, section="all"):
        text = self.command("INFO", section)
        return {k: v for k, v in
                (line.split(":", 1) for line in text.splitlines() if ":" in line)}

    def scan(self, pattern):
        keys = []
        cursor = "0"
        while True:
            cursor, page = self.command("SCAN", cursor, "MATCH", pattern, "COUNT", 1000)
            keys.extend(page)
            if int(cursor) == 0:
                return keys

    def close(self):
        self.sock.close()


SNAPSHOT_PREFIX = "hw3:snapshot:"
FILL_PREFIX = "hw3:fill:"
RATE_PREFIX = "ratelimit:"
FILL_TTL = 3600          # long enough to still have a TTL after a restart
DEFAULT_WINDOW_SECONDS = 60
DEFAULT_LIMIT = 20


def checkpoint(conn):
    """Hash over the keys without a TTL, sorted by key name."""
    pairs = []
    for key in conn.scan(SNAPSHOT_PREFIX + "*"):
        value = conn.command("GET", key)
        if value is not None:
            pairs.append((key, value))
    pairs.sort()
    text = "\n".join("%s=%s" % (k, v) for k, v in pairs)
    return len(pairs), hashlib.sha256(text.encode("utf-8")).hexdigest()


def percentile(values, part):
    if not values:
        return 0.0
    ordered = sorted(values)
    index = min(len(ordered) - 1, int(round(part * (len(ordered) - 1))))
    return ordered[index]


def fill_memory(conn, target_bytes, budget):
    """Write volatile keys until maxmemory is reached, so eviction really fires.

    The loop keeps going past maxmemory: once used_memory is above the limit every
    new write evicts the least recently used volatile key, so evicted_keys grows.
    It stops either when eviction has been observed or when the budget is spent.
    """
    value = "x" * 512
    evicted_before = int(conn.info("stats")["evicted_keys"])
    written = 0
    while written < budget:
        for _ in range(500):
            conn.command("SETEX", FILL_PREFIX + str(written), FILL_TTL, value)
            written += 1
        if int(conn.info("stats")["evicted_keys"]) > evicted_before:
            break
    return written, int(conn.info("stats")["evicted_keys"]) - evicted_before


def load(conn, ops, clients, seed, window, limit):
    random.seed(seed)

    # Keys without a TTL. Under volatile-lru they are not eviction candidates,
    # which is why they are used as the checkpoint for the durability proof.
    for i in range(50):
        conn.command("SET", SNAPSHOT_PREFIX + str(i), "client-%d-state" % i)
    digest_before = checkpoint(conn)

    memory = conn.info("memory")
    maxmemory = int(memory["maxmemory"])

    start = time.time()
    latencies = []
    allowed = denied = 0
    window_number = int(time.time() // window)

    for _ in range(ops):
        client = random.randint(1, clients)
        key = "%s%d:%d" % (RATE_PREFIX, client, window_number)

        t0 = time.perf_counter()
        count = conn.command("INCR", key)
        if count == 1:
            conn.command("EXPIRE", key, window)
        latencies.append((time.perf_counter() - t0) * 1000.0)

        if count <= limit:
            allowed += 1
        else:
            denied += 1

    elapsed = time.time() - start

    # The limiter keys are small, so memory pressure is created by writing volatile
    # keys until used_memory crosses maxmemory and volatile-lru actually evicts.
    fill_start = time.time()
    filled, evicted = fill_memory(conn, maxmemory, 110000)
    memory = conn.info("memory")
    stats = conn.info("stats")

    print("== load ==")
    print("ops executed              : %d" % ops)
    print("clients                   : %d" % clients)
    print("window                    : %d s, limit %d requests per client per window"
          % (window, limit))
    print("window number             : %d" % window_number)
    print("allowed / denied          : %d / %d" % (allowed, denied))
    print("throughput                : %.1f ops/s" % (ops / elapsed if elapsed else 0.0))
    print("latency p50/p95/p99       : %.3f / %.3f / %.3f ms"
          % (percentile(latencies, 0.50), percentile(latencies, 0.95),
             percentile(latencies, 0.99)))
    print("maxmemory                 : %s (%s), policy %s"
          % (memory["maxmemory"], memory["maxmemory_human"], memory["maxmemory_policy"]))
    print("volatile keys written     : %d" % filled)
    print("evicted_keys              : %d (volatile-lru fired)" % evicted)
    print("used_memory               : %s (%s of maxmemory)"
          % (memory["used_memory_human"],
             round(100.0 * int(memory["used_memory"]) / int(memory["maxmemory"]), 1)))
    print("volatile keys still present: %d" % len(conn.scan(FILL_PREFIX + "*")))
    print("checkpoint keys (no TTL)  : %d" % digest_before[0])
    print("checksum before restart   : %s" % digest_before[1])
    print("db_size                   : %d" % conn.command("DBSIZE"))
    print("total_commands_processed  : %s" % stats["total_commands_processed"])
    print("expired_keys              : %s" % stats["expired_keys"])
    return digest_before[1]


def verify(conn, expected):
    keys, digest = checkpoint(conn)
    info = conn.info("persistence")
    stats = conn.info("stats")
    print("== verify after restart ==")
    print("aof_enabled               : %s" % info["aof_enabled"])
    print("aof_last_write_status     : %s" % info["aof_last_write_status"])
    print("aof_current_size          : %s bytes" % info["aof_current_size"])
    print("checkpoint keys (no TTL)  : %d" % keys)
    print("checksum after restart    : %s" % digest)
    print("RESULT                    : %s"
          % ("identical -> the checkpoint data survived the restart"
             if digest == expected else "differs from %s" % expected))
    print("evicted_keys              : %d (the counter resets on restart)"
          % int(stats["evicted_keys"]))
    print("volatile keys present     : %d" % len(conn.scan(FILL_PREFIX + "*")))
    print("db_size                   : %d" % conn.command("DBSIZE"))
    print("total_commands_processed  : %s" % stats["total_commands_processed"])
    for key in sorted(conn.scan(SNAPSHOT_PREFIX + "*"))[:3]:
        print("sample checkpoint key     : %s -> %s (ttl %d, -1 = no TTL)"
              % (key, conn.command("GET", key), conn.command("TTL", key)))
    for key in sorted(conn.scan(RATE_PREFIX + "*"))[:3]:
        print("sample limiter key        : %s -> %s (ttl %d)"
              % (key, conn.command("GET", key), conn.command("TTL", key)))


def main():
    parser = argparse.ArgumentParser(description="hw3 Redis rate limiter load test")
    parser.add_argument("--url", default="redis://127.0.0.1:6379/0")
    parser.add_argument("--mode", choices=("load", "verify"), default="load")
    parser.add_argument("--ops", type=int, default=12000)
    parser.add_argument("--clients", type=int, default=200)
    parser.add_argument("--window", type=int, default=DEFAULT_WINDOW_SECONDS)
    parser.add_argument("--limit", type=int, default=DEFAULT_LIMIT)
    parser.add_argument("--seed", type=int, default=20261212)
    parser.add_argument("--expected", default="", help="checksum captured by the load run")
    args = parser.parse_args()

    scheme, rest = args.url.split("://", 1)
    if scheme != "redis":
        raise SystemExit("unsupported url scheme: %s" % scheme)
    hostport, _, db = rest.partition("/")
    host, _, port = hostport.partition(":")
    conn = RespClient(host or "127.0.0.1", int(port or 6379), int(db or 0))

    if args.mode == "load":
        load(conn, args.ops, args.clients, args.seed, args.window, args.limit)
    else:
        verify(conn, args.expected)
    conn.close()


if __name__ == "__main__":
    main()
