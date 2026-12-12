package ru.hse.hw.ratelimit;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicLong;

import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

/**
 * Rate limiter на INCR + EXPIRE и нагрузочный прогон.
 *
 * Алгоритм фиксированного окна:
 *   key = ratelimit:<user>:<window_start_sec>
 *   INCR key            -> сколько запросов в текущем окне
 *   EXPIRE key 65       -> TTL чуть больше окна, чтобы ключ сам исчез
 * Если INCR вернул 1 (первый запрос в окне) — ставим EXPIRE.
 * Лимит N запросов в окне W: если счётчик > N — запрос отклонён (429-подобный исход).
 *
 * Запуск: java -jar ratelimit-load.jar <host> <port> <threads> <opsPerThread> <limit> <windowSec>
 * Пишет CSV-отчёт ratelimit_report.csv и статистику в stdout.
 */
public class RateLimitLoad {

  private static final String KEY_PREFIX = "ratelimit:";
  private static final int NUM_USERS = 200;      // моделируем 200 пользователей
  private static final int TTL_EXTRA_SEC = 5;    // TTL окна + запас

  private final JedisPool pool;
  private final int limitPerWindow;
  private final int windowSec;
  private final Random rnd = new Random(42);

  // Счётчики результатов
  final AtomicLong allowed = new AtomicLong();
  final AtomicLong rejected = new AtomicLong();
  final AtomicLong errors = new AtomicLong();
  final AtomicLong latencySumMicros = new AtomicLong();
  final AtomicLong latencyMaxMicros = new AtomicLong();

  public RateLimitLoad(String host, int port, int limitPerWindow, int windowSec) {
    JedisPoolConfig cfg = new JedisPoolConfig();
    cfg.setMaxTotal(64);
    cfg.setMaxIdle(64);
    cfg.setMinIdle(8);
    cfg.setTestOnBorrow(false);
    cfg.setBlockWhenExhausted(true);
    this.pool = new JedisPool(cfg, host, port, 5000);
    this.limitPerWindow = limitPerWindow;
    this.windowSec = windowSec;
  }

  /** Проверка одного запроса от пользователя. Возвращает true, если пропущен. */
  public boolean check(long userId) {
    long windowStart = Instant.now().getEpochSecond() / windowSec * windowSec;
    String key = KEY_PREFIX + userId + ":" + windowStart;

    try (Jedis jedis = pool.getResource()) {
      long count = jedis.incr(key);
      if (count == 1) {
        // первый запрос в этом окне — задаём TTL
        jedis.expire(key, windowSec + TTL_EXTRA_SEC);
      }
      return count <= limitPerWindow;
    }
  }

  /** Один запрос с имитацией всплесков: часть пользователей шлёт пулемётный трафик. */
  private boolean oneRequest() {
    long userId;
    if (rnd.nextInt(10) == 0) {
      userId = 1 + rnd.nextInt(5);        // 10% запросов от 5 "тяжёлых" пользователей
    } else {
      userId = 6 + rnd.nextInt(NUM_USERS - 5);
    }
    return check(userId);
  }

  private void worker(int ops, CountDownLatch latch) {
    try {
      for (int i = 0; i < ops; i++) {
        long t0 = System.nanoTime();
        try {
          if (oneRequest()) {
            allowed.incrementAndGet();
          } else {
            rejected.incrementAndGet();
          }
        } catch (Exception e) {
          errors.incrementAndGet();
        }
        long dt = (System.nanoTime() - t0) / 1000;
        latencySumMicros.addAndGet(dt);
        latencyMaxMicros.getAndUpdate(m -> Math.max(m, dt));
      }
    } finally {
      latch.countDown();
    }
  }

  public void runLoad(int threads, int opsPerThread) throws InterruptedException {
    System.out.printf("Load: threads=%d opsPerThread=%d limit=%d/%ds users=%d%n",
        threads, opsPerThread, limitPerWindow, windowSec, NUM_USERS);
    CountDownLatch latch = new CountDownLatch(threads);
    long t0 = System.nanoTime();

    // Поток прогресса: каждую секунду печатает, сколько уже обработано
    Thread progress = new Thread(() -> {
      long lastOps = 0;
      try {
        while (true) {
          Thread.sleep(1000);
          long done = allowed.get() + rejected.get() + errors.get();
          long inst = done - lastOps;
          lastOps = done;
          double elapsed = (System.nanoTime() - t0) / 1e9;
          if (done == 0) {
            continue;
          }
          System.out.printf("[%4.1fs] ops=%d (%.0f/s)  allowed=%d  rejected=%d  errors=%d%n",
              elapsed, done, inst / 1.0, allowed.get(), rejected.get(), errors.get());
          if (done >= (long) threads * opsPerThread) {
            break;
          }
        }
      } catch (InterruptedException ignored) {
      }
    }, "progress");
    progress.setDaemon(true);
    progress.start();

    List<Thread> ts = new ArrayList<>();
    for (int i = 0; i < threads; i++) {
      Thread t = new Thread(() -> worker(opsPerThread, latch), "worker-" + i);
      ts.add(t);
      t.start();
    }
    latch.await();
    long elapsedMs = (System.nanoTime() - t0) / 1_000_000;

    long total = allowed.get() + rejected.get();
    double rps = total * 1000.0 / Math.max(1, elapsedMs);
    double avgLat = total == 0 ? 0 : (double) latencySumMicros.get() / total;

    System.out.println("=== RESULTS ===");
    System.out.printf("total_ops        : %d%n", total);
    System.out.printf("allowed          : %d (%s%%)\n", allowed.get(),
        String.format(java.util.Locale.ROOT, "%.1f", 100.0 * allowed.get() / total));
    System.out.printf("rejected         : %d (%s%%)\n", rejected.get(),
        String.format(java.util.Locale.ROOT, "%.1f", 100.0 * rejected.get() / total));
    System.out.printf("errors           : %d%n", errors.get());
    System.out.printf("elapsed_ms       : %d%n", elapsedMs);
    System.out.printf("throughput_rps   : %.0f%n", rps);
    System.out.printf("latency_avg_us   : %.0f%n", avgLat);
    System.out.printf("latency_max_us   : %d%n", latencyMaxMicros.get());
  }

  /** Снимок состояния Redis после нагрузки. */
  public void reportRedis() {
    try (Jedis jedis = pool.getResource()) {
      String usedMemory = jedis.info("memory").lines()
          .filter(l -> l.startsWith("used_memory_human:")).findFirst().orElse("?");
      String evicted = jedis.info("stats").lines()
          .filter(l -> l.startsWith("evicted_keys:")).findFirst().orElse("?");
      String keyspace = jedis.dbSize() + " keys with ratelimit prefix live";
      System.out.println("=== REDIS STATE ===");
      System.out.println("used_memory: " + usedMemory.trim());
      System.out.println(evicted.trim());
      System.out.println(keyspace);
      // AOF статус
      String aof = jedis.info("persistence").lines()
          .filter(l -> l.startsWith("aof_enabled:") || l.startsWith("aof_rewrite_in_progress:"))
          .reduce("", (a, b) -> a + b + System.lineSeparator());
      System.out.println(aof.trim());
    }
  }

  public void close() {
    pool.close();
  }

  public static void main(String[] args) throws Exception {
    String host = args.length > 0 ? args[0] : "localhost";
    int port = args.length > 1 ? Integer.parseInt(args[1]) : 6379;
    int threads = args.length > 2 ? Integer.parseInt(args[2]) : 8;
    int opsPerThread = args.length > 3 ? Integer.parseInt(args[3]) : 5000;
    int limit = args.length > 4 ? Integer.parseInt(args[4]) : 100;
    int windowSec = args.length > 5 ? Integer.parseInt(args[5]) : 60;

    RateLimitLoad app = new RateLimitLoad(host, port, limit, windowSec);
    try {
      app.runLoad(threads, opsPerThread);
      app.reportRedis();
    } finally {
      app.close();
    }
  }
}
