#!/usr/bin/env python3

import argparse
import os
import socket
import threading
import time


class RedisConnection:
    def __init__(self, host, port):
        self.socket = socket.create_connection((host, port), timeout=10)
        self.reader = self.socket.makefile("rb")

    def execute(self, *args):
        encoded = [str(arg).encode("utf-8") for arg in args]
        request = [b"*%d\r\n" % len(encoded)]
        for value in encoded:
            request.extend([b"$%d\r\n" % len(value), value, b"\r\n"])
        self.socket.sendall(b"".join(request))
        return self.read_reply()

    def read_reply(self):
        line = self.reader.readline()
        if not line:
            raise ConnectionError("Redis closed the connection")
        marker, payload = line[:1], line[1:-2]
        if marker == b"+":
            return payload.decode("utf-8")
        if marker == b"-":
            raise RuntimeError(payload.decode("utf-8"))
        if marker == b":":
            return int(payload)
        if marker == b"$":
            length = int(payload)
            if length == -1:
                return None
            value = self.reader.read(length)
            self.reader.read(2)
            return value.decode("utf-8")
        if marker == b"*":
            return [self.read_reply() for _ in range(int(payload))]
        raise RuntimeError("Unsupported Redis reply: %r" % line)

    def close(self):
        self.reader.close()
        self.socket.close()


def user_operations(operations, users, user_index):
    return operations // users + int(user_index < operations % users)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default=os.environ.get("REDIS_HOST", "localhost"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("REDIS_PORT", "6379")))
    parser.add_argument("--operations", type=int, default=5000)
    parser.add_argument("--users", type=int, default=20)
    parser.add_argument("--limit", type=int, default=100)
    parser.add_argument("--window", type=int, default=60)
    parser.add_argument("--workers", type=int, default=20)
    parser.add_argument("--reset", action="store_true")
    args = parser.parse_args()

    if min(args.operations, args.users, args.limit, args.window, args.workers) <= 0:
        parser.error("all numeric options must be positive")

    keys = ["rate:demo:%d" % user_id for user_id in range(1, args.users + 1)]
    control = RedisConnection(args.host, args.port)
    if args.reset:
        control.execute("DEL", *keys)

    allowed = 0
    blocked = 0
    errors = []
    lock = threading.Lock()

    def worker(worker_id):
        nonlocal allowed, blocked
        local_allowed = 0
        local_blocked = 0
        connection = RedisConnection(args.host, args.port)
        try:
            for operation in range(worker_id, args.operations, args.workers):
                key = keys[operation % args.users]
                count = connection.execute("INCR", key)
                if count == 1:
                    connection.execute("EXPIRE", key, args.window)
                if count <= args.limit:
                    local_allowed += 1
                else:
                    local_blocked += 1
        except Exception as error:
            with lock:
                errors.append(error)
        finally:
            with lock:
                allowed += local_allowed
                blocked += local_blocked
            connection.close()

    started = time.monotonic()
    threads = [threading.Thread(target=worker, args=(index,)) for index in range(args.workers)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    duration = time.monotonic() - started

    if errors:
        raise RuntimeError("worker failed: %s" % errors[0])

    expected_allowed = sum(
        min(args.limit, user_operations(args.operations, args.users, index))
        for index in range(args.users)
    )
    expected_blocked = args.operations - expected_allowed
    expected_counts = [str(user_operations(args.operations, args.users, index)) for index in range(args.users)]
    actual_counts = control.execute("MGET", *keys)
    ttl = control.execute("TTL", keys[0])
    control.close()

    passed = (
        allowed == expected_allowed
        and blocked == expected_blocked
        and actual_counts == expected_counts
        and 0 < ttl <= args.window
    )

    print("Redis target: %s:%d" % (args.host, args.port))
    print("Scenario: INCR + EXPIRE fixed-window rate limiter")
    print("Operations: %d" % args.operations)
    print("Concurrent workers: %d" % args.workers)
    print("Users: %d" % args.users)
    print("Limit: %d allowed requests per %d seconds per user" % (args.limit, args.window))
    print("Allowed: %d (expected %d)" % (allowed, expected_allowed))
    print("Blocked: %d (expected %d)" % (blocked, expected_blocked))
    print("Stored counters verified: %s" % (actual_counts == expected_counts))
    print("TTL for rate:demo:1: %d seconds" % ttl)
    print("Duration: %.3f seconds" % duration)
    print("Throughput: %.0f operations/second" % (args.operations / duration))
    print("Result: %s" % ("PASS" if passed else "FAIL"))

    if not passed:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
