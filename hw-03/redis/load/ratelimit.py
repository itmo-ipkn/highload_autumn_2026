"""Ограничитель частоты запросов: фиксированное окно на INCR + EXPIRE."""
import time

import redis


class RateLimiter:
    def __init__(self, client: redis.Redis, limit: int, window_sec: int):
        self.client = client
        self.limit = limit
        self.window_sec = window_sec

    def key(self, user: str, now: float) -> tuple[str, int]:
        """Ключ счётчика: один на пользователя и на окно. Номер окна — время, делённое нацело на длину окна."""
        window = int(now // self.window_sec)
        return f"rl:{user}:{window}", window

    def allow(self, user: str) -> tuple[bool, int]:
        """Возвращает (пропустить ли запрос, номер окна)."""
        key, window = self.key(user, time.time())
        # MULTI/EXEC: INCR и EXPIRE выполняются атомарно, счётчик не может остаться без TTL,
        # даже если клиент упадёт между командами.
        pipe = self.client.pipeline(transaction=True)
        pipe.incr(key)
        pipe.expire(key, self.window_sec)
        count, _ = pipe.execute()
        return count <= self.limit, window
