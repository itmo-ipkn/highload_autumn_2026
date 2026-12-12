package lab;

import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;
import redis.clients.jedis.Pipeline;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicLong;

public class RateLimiterLoadTest {

    static String env(String name, String def) {
        String v = System.getenv(name);
        return (v == null || v.isEmpty()) ? def : v;
    }

    static final String HOST = env("REDIS_HOST", "localhost");
    static final int LIMIT = Integer.parseInt(env("LIMIT", "100"));
    static final int WINDOW = Integer.parseInt(env("WINDOW_SECONDS", "120"));
    static final int USERS = Integer.parseInt(env("USERS", "20"));
    static final int REQ_PER_USER = Integer.parseInt(env("REQUESTS_PER_USER", "1000"));
    static final int THREADS = Integer.parseInt(env("THREADS", "16"));
    static final int STRESS_KEYS = Integer.parseInt(env("STRESS_KEYS", "1500000"));

    static final String SCRIPT =
            "local c = redis.call('INCR', KEYS[1]) " +
                    "if c == 1 then redis.call('EXPIRE', KEYS[1], ARGV[1]) end " +
                    "return c";

    static boolean allow(Jedis jedis, String user) {
        Object res = jedis.eval(SCRIPT,
                Collections.singletonList("rl:" + user),
                Collections.singletonList(String.valueOf(WINDOW)));
        return ((Long) res) <= LIMIT;
    }

    static String infoField(Jedis j, String section, String field) {
        for (String line : j.info(section).split("\r?\n")) {
            if (line.startsWith(field + ":")) return line.substring(field.length() + 1).trim();
        }
        return "?";
    }

    public static void main(String[] args) throws Exception {
        JedisPoolConfig cfg = new JedisPoolConfig();
        cfg.setMaxTotal(THREADS + 4);
        JedisPool pool = new JedisPool(cfg, HOST, 6379);

        try (Jedis j = pool.getResource()) {
            j.flushDB();
            System.out.println("=== Redis: appendonly=" + j.configGet("appendonly").get("appendonly")
                    + ", maxmemory=" + j.configGet("maxmemory").get("maxmemory")
                    + ", policy=" + j.configGet("maxmemory-policy").get("maxmemory-policy") + " ===");
        }

        int total = USERS * REQ_PER_USER;
        AtomicLong allowed = new AtomicLong(), blocked = new AtomicLong(), errors = new AtomicLong();
        long[][] latencies = new long[THREADS][];

        System.out.printf("%n[Этап 1] %d запросов, %d пользователей, %d потоков, лимит %d за %d с%n",
                total, USERS, THREADS, LIMIT, WINDOW);

        ExecutorService exec = Executors.newFixedThreadPool(THREADS);
        List<Future<?>> futures = new ArrayList<>();
        long t0 = System.nanoTime();
        for (int t = 0; t < THREADS; t++) {
            final int tid = t;
            futures.add(exec.submit(() -> {
                int cnt = 0;
                for (int n = tid; n < total; n += THREADS) cnt++;
                long[] lat = new long[cnt];
                int i = 0;
                try (Jedis j = pool.getResource()) {
                    for (int n = tid; n < total; n += THREADS) {
                        String user = "user:" + (n % USERS);
                        long s = System.nanoTime();
                        try {
                            if (allow(j, user)) allowed.incrementAndGet(); else blocked.incrementAndGet();
                        } catch (Exception e) {
                            errors.incrementAndGet();
                        }
                        lat[i++] = System.nanoTime() - s;
                    }
                }
                latencies[tid] = lat;
            }));
        }
        for (Future<?> f : futures) f.get();
        exec.shutdown();
        double sec = (System.nanoTime() - t0) / 1e9;

        long[] all = Arrays.stream(latencies).flatMapToLong(Arrays::stream).sorted().toArray();
        long expectedAllowed = (long) USERS * Math.min(LIMIT, REQ_PER_USER);

        System.out.printf("  время:            %.2f с%n", sec);
        System.out.printf("  пропускная способность: %.0f операций/с%n", total / sec);
        System.out.printf("  задержка p50 / p99 / max: %.3f / %.3f / %.3f мс%n",
                all[all.length / 2] / 1e6, all[(int) (all.length * 0.99)] / 1e6, all[all.length - 1] / 1e6);
        System.out.printf("  разрешено: %d (ожидалось %d)%n", allowed.get(), expectedAllowed);
        System.out.printf("  отклонено: %d, ошибок: %d%n", blocked.get(), errors.get());
        System.out.println("  КОРРЕКТНОСТЬ: " + (allowed.get() == expectedAllowed && errors.get() == 0 ? "PASS" : "FAIL"));

        try (Jedis j = pool.getResource()) {
            System.out.println("  пример ключа: rl:user:0 = " + j.get("rl:user:0") + ", TTL = " + j.ttl("rl:user:0") + " с");
            j.set("demo:marker", "я без TTL и должен пережить вытеснение");
        }

        System.out.printf("%n[Этап 2] %d уникальных ключей с TTL при maxmemory 64mb%n", STRESS_KEYS);
        AtomicLong stressErrors = new AtomicLong();
        ExecutorService exec2 = Executors.newFixedThreadPool(THREADS);
        List<Future<?>> f2 = new ArrayList<>();
        long t1 = System.nanoTime();
        for (int t = 0; t < THREADS; t++) {
            final int tid = t;
            f2.add(exec2.submit(() -> {
                try (Jedis j = pool.getResource()) {
                    Pipeline p = j.pipelined();
                    int inBatch = 0;
                    for (int n = tid; n < STRESS_KEYS; n += THREADS) {
                        p.eval(SCRIPT, 1, "rl:stress:" + n, String.valueOf(WINDOW));
                        if (++inBatch == 500) { p.sync(); inBatch = 0; }
                    }
                    p.sync();
                } catch (Exception e) {
                    stressErrors.incrementAndGet();
                    System.out.println("  ошибка: " + e.getMessage());
                }
            }));
        }
        for (Future<?> f : f2) f.get();
        exec2.shutdown();
        double sec2 = (System.nanoTime() - t1) / 1e9;

        try (Jedis j = pool.getResource()) {
            System.out.printf("  время: %.2f с, %.0f операций/с, ошибок записи: %d%n",
                    sec2, STRESS_KEYS / sec2, stressErrors.get());
            System.out.println("  used_memory_human:  " + infoField(j, "memory", "used_memory_human"));
            System.out.println("  maxmemory_human:    " + infoField(j, "memory", "maxmemory_human"));
            System.out.println("  evicted_keys:       " + infoField(j, "stats", "evicted_keys"));
            System.out.println("  ключей сейчас (DBSIZE): " + j.dbSize() + " из " + (STRESS_KEYS + USERS) + " записанных");
            System.out.println("  demo:marker (без TTL) жив: " + (j.get("demo:marker") != null));
        }
        pool.close();
    }
}
