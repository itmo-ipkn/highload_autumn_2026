import redis.clients.jedis.Jedis;

import java.time.Instant;
import java.util.Arrays;
import java.util.Locale;
import java.util.UUID;

public class RedisLoad {
    private static int parameter(String name, int fallback, int max) {
        int value = Integer.parseInt(System.getenv().getOrDefault(name, Integer.toString(fallback)));
        if (value < 1 || value > max) throw new IllegalArgumentException(name + " must be 1.." + max);
        return value;
    }

    private static void require(boolean ok, String message) {
        if (!ok) throw new IllegalStateException(message);
    }

    private static void check(Jedis client, String prefix) throws InterruptedException {
        String a = prefix + "a", b = prefix + "b";
        int limit = 2, seconds = 3;
        require(RateLimiter.allow(client, a, limit, seconds), "first request must pass");
        long first = client.pttl(a);
        require(first > 0 && first <= 3000, "missing or invalid TTL: " + first);
        Thread.sleep(350);
        require(RateLimiter.allow(client, a, limit, seconds), "request at the limit must pass");
        require(!RateLimiter.allow(client, a, limit, seconds), "request over the limit must be denied");
        long remaining = client.pttl(a);
        require(remaining > 0 && remaining < first - 200, "window was extended or removed");
        require("3".equals(client.get(a)), "counter must include the denied request");
        require(RateLimiter.allow(client, b, limit, seconds), "second user must have a separate counter");
        System.out.printf("A: allow, allow, deny | B: allow | TTL A: %d → %d ms%n", first, remaining);
        Thread.sleep(remaining + 100);
        require(!client.exists(a), "counter survived its window");
        require(RateLimiter.allow(client, a, limit, seconds), "new window must allow requests");
        require("1".equals(client.get(a)) && client.pttl(a) > 0, "new counter or TTL is wrong");
        System.out.println("OK: key expired, first request in the new window allowed");
    }

    private static void load(Jedis client, String prefix) {
        int count = parameter("ITERATIONS", 10000, 1000000);
        int users = parameter("LIMIT_USERS", 100, 1000000);
        int limit = parameter("RATE_LIMIT", 50, 1000000);
        int seconds = parameter("WINDOW_SECONDS", 60, 86400);
        long[] nanos = new long[count];
        int allowed = 0;
        System.out.printf("%s | requests=%d users=%d limit=%d window=%ds%n",
                Instant.now(), count, users, limit, seconds);
        System.out.println("Inspect: ./scripts/redis-status " + prefix + "0");
        long start = System.nanoTime();
        for (int i = 0; i < count; i++) {
            String key = prefix + (i % users);
            long t = System.nanoTime();
            if (RateLimiter.allow(client, key, limit, seconds)) allowed++;
            nanos[i] = System.nanoTime() - t;
        }
        double elapsed = (System.nanoTime() - start) / 1e9;
        Arrays.sort(nanos);
        System.out.printf(Locale.ROOT,
                "allowed=%d denied=%d | %.3fs | %.1f requests/s | p50=%.3f ms | p95=%.3f ms%n",
                allowed, count - allowed, elapsed, count / elapsed, nanos[(count - 1) / 2] / 1e6,
                nanos[(int)Math.ceil(count * 0.95) - 1] / 1e6);
        if (elapsed < seconds) {
            long expected = Math.min(count, (long) users * limit);
            require(allowed == expected, "one-window check failed, expected allowed=" + expected);
        } else {
            System.out.println("Multiple windows possible, single-window totals not checked");
        }
    }

    public static void main(String[] args) throws InterruptedException {
        if (args.length > 1) throw new IllegalArgumentException("Expected --ping, --check or no argument");
        String prefix = "limit:" + UUID.randomUUID() + ":";
        try (var client = new Jedis("redis", 6379)) {
            require(client.ping().equals("PONG"), "Redis unavailable");
            switch (args.length == 0 ? "" : args[0]) {
                case "--ping" -> System.out.println("Redis PONG (connection test only)");
                case "--check" -> check(client, prefix);
                case "" -> load(client, prefix);
                default -> throw new IllegalArgumentException("Expected --ping, --check or no argument");
            }
        }
    }
}
