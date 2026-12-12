#!/usr/bin/env python3
"""Сценарий нагрузки части 3: rate limiter (INCR + EXPIRE) через Lua.

Что происходит: 50 «пользователей» делают по 100 запросов, лимит — 10 запросов
в минуту на пользователя. Счётчик и установка TTL выполняются ОДНИМ Lua-скриптом,
поэтому падение между INCR и EXPIRE невозможно (иначе ключ остался бы без TTL навсегда).

Клиент Redis реализован на stdlib (протокол RESP) — чтобы в контейнер не тащить зависимости.

Запуск: docker compose --profile tools run --rm redis-load
"""

import os
import socket
import sys
import time

HOST = os.getenv("REDIS_HOST", "redis")
PORT = int(os.getenv("REDIS_PORT", "6379"))
USERS = int(os.getenv("USERS", "50"))
REQUESTS_PER_USER = int(os.getenv("REQUESTS_PER_USER", "100"))
LIMIT = int(os.getenv("LIMIT", "10"))
WINDOW = int(os.getenv("WINDOW", "60"))

# ключ -> счётчик; TTL ставится только при первом инкременте (иначе окно продлевалось бы)
RATE_LIMIT_LUA = """
local current = redis.call('INCR', KEYS[1])
if current == 1 then
  redis.call('EXPIRE', KEYS[1], ARGV[1])
end
return current
"""


class Redis:
    """Минимальный клиент: только то, что нужно сценарию."""

    def __init__(self, host, port):
        self.sock = socket.create_connection((host, port), timeout=10)
        self.reader = self.sock.makefile("rb")

    @staticmethod
    def _encode(args):
        chunks = [f"*{len(args)}\r\n".encode()]
        for arg in args:
            data = arg.encode() if isinstance(arg, str) else arg
            chunks.append(f"${len(data)}\r\n".encode() + data + b"\r\n")
        return b"".join(chunks)

    def _read(self):
        line = self.reader.readline()
        if not line:
            raise ConnectionError("соединение закрыто сервером")
        kind, payload = line[:1], line[1:-2]
        if kind == b"+":
            return payload.decode()
        if kind == b"-":
            return RuntimeError(payload.decode())
        if kind == b":":
            return int(payload)
        if kind == b"$":
            size = int(payload)
            if size == -1:
                return None
            return self.reader.read(size + 2)[:-2].decode()
        if kind == b"*":
            count = int(payload)
            if count == -1:
                return None
            return [self._read() for _ in range(count)]
        raise ValueError(f"неожиданный ответ Redis: {line!r}")

    def cmd(self, *args):
        self.sock.sendall(self._encode(args))
        return self._read()

    def close(self):
        self.reader.close()
        self.sock.close()


def main():
    client = Redis(HOST, PORT)
    allowed = denied = 0
    started = time.perf_counter()

    for user in range(1, USERS + 1):
        key = f"ratelimit:user:{user}"
        for _ in range(REQUESTS_PER_USER):
            current = client.cmd("EVAL", RATE_LIMIT_LUA, "1", key, str(WINDOW))
            if isinstance(current, Exception):
                sys.exit(f"ошибка Redis: {current}")
            if current <= LIMIT:
                allowed += 1
            else:
                denied += 1

    elapsed = time.perf_counter() - started
    total = allowed + denied

    ttl_left = client.cmd("TTL", f"ratelimit:user:{USERS}")
    memory = client.cmd("INFO", "memory")
    stats = client.cmd("INFO", "stats")
    client.close()

    def pick(info, field):
        for line in info.splitlines():
            if line.startswith(field + ":"):
                return line.split(":", 1)[1].strip()
        return "?"

    print("=== rate limiter: 50 пользователей × 100 запросов, лимит 10/мин ===")
    print(f"всего операций : {total}")
    print(f"разрешено      : {allowed}")
    print(f"заблокировано  : {denied} (ожидаем {total - USERS * LIMIT})")
    print(f"время          : {elapsed:.2f} с, {total / elapsed:.0f} операций/с")
    print()
    print("=== состояние ключей ===")
    print(f"TTL последнего ключа   : {ttl_left} с")
    print()
    print("=== INFO ===")
    print(f"used_memory            : {pick(memory, 'used_memory_human')}")
    print(f"maxmemory              : {pick(memory, 'maxmemory_human')}")
    print(f"maxmemory_policy       : {pick(memory, 'maxmemory_policy')}")
    print(f"evicted_keys           : {pick(stats, 'evicted_keys')}")


if __name__ == "__main__":
    main()
