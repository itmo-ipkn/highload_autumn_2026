#!/usr/bin/env python3

import socket
from typing import Any, BinaryIO


class RedisError(RuntimeError):
    pass


def encode_command(*args: Any) -> bytes:
    parts = [f"*{len(args)}\r\n".encode("utf-8")]
    for arg in args:
        value = str(arg).encode("utf-8")
        parts.append(f"${len(value)}\r\n".encode("utf-8"))
        parts.append(value)
        parts.append(b"\r\n")
    return b"".join(parts)


def parse_reply(stream: BinaryIO) -> Any:
    line = stream.readline()
    if not line:
        raise RedisError("connection closed by the server")
    head, body = line[:1], line[1:].rstrip(b"\r\n")
    if head == b"+":
        return body.decode("utf-8")
    if head == b"-":
        raise RedisError(body.decode("utf-8"))
    if head == b":":
        return int(body)
    if head == b"$":
        if body == b"-1":
            return None
        length = int(body)
        data = stream.read(length)
        stream.read(2)  # trailing CRLF
        return data.decode("utf-8")
    if head == b"*":
        if body == b"-1":
            return None
        return [parse_reply(stream) for _ in range(int(body))]
    raise RedisError(f"unexpected reply type: {line!r}")


class RedisClient:

    def __init__(
        self, host: str = "localhost", port: int = 6379, timeout: float = 10.0
    ) -> None:
        self.host = host
        self.port = port
        try:
            self._socket = socket.create_connection((host, port), timeout=timeout)
        except OSError as exc:
            raise RedisError(f"connection failed: {host}:{port} - {exc}") from exc
        self._stream = self._socket.makefile("rb")

    def command(self, *args: Any) -> Any:
        self._socket.sendall(encode_command(*args))
        return parse_reply(self._stream)

    def close(self) -> None:
        self._stream.close()
        self._socket.close()

    def __enter__(self) -> "RedisClient":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()
