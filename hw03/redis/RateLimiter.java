import redis.clients.jedis.Jedis;
import redis.clients.jedis.args.ExpiryOption;

/** One independent counter per key. A window starts with its first request. */
final class RateLimiter {
    static boolean allow(Jedis client, String key, int limit, int windowSeconds) {
        if (limit < 1 || windowSeconds < 1) {
            throw new IllegalArgumentException("limit and window must be positive");
        }
        try (var tx = client.multi()) {
            var count = tx.incr(key);
            // NX prevents a subsequent request from moving the expiry forward.
            var expiry = tx.expire(key, windowSeconds, ExpiryOption.NX);
            tx.exec();
            expiry.get(); // Propagate Redis command errors even when INCR succeeded.
            return count.get() <= limit;
        }
    }
}
