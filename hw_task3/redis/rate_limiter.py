from redis import Redis


RATE_LIMIT_SCRIPT = """
local count = redis.call('INCR', KEYS[1])

if count == 1 then
    redis.call('EXPIRE', KEYS[1], ARGV[1])
end

local ttl = redis.call('TTL', KEYS[1])

return {count, ttl}
"""


class RateLimiter:
    def __init__(
        self,
        client: Redis,
        limit: int = 100,
        window_seconds: int = 60,
    ):
        if limit <= 0 or window_seconds <= 0:
            raise ValueError("Limit and window must be positive")

        self.limit = limit
        self.window_seconds = window_seconds
        self.script = client.register_script(RATE_LIMIT_SCRIPT)

    def check(self, user_id: str) -> dict:
        key = f"rate_limit:{user_id}"

        count, ttl = self.script(
            keys=[key],
            args=[self.window_seconds],
        )

        return {
            "allowed": count <= self.limit,
            "count": count,
            "remaining": max(0, self.limit - count),
            "retry_after": max(0, ttl),
        }
