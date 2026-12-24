package com.example.redis;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicLong;

/**
 * No external dependencies: javac LoadTest.java && java LoadTest
 *   args: [host] [port] [threads] [requestsPerThread] [users] [limit] [windowSec]
 */
public final class LoadTest {

    static final class Resp implements AutoCloseable {
        private final Socket socket;
        private final BufferedOutputStream out;
        private final BufferedInputStream in;

        Resp(String host, int port) throws IOException {
            socket = new Socket();
            socket.connect(new InetSocketAddress(host, port), 5000);
            socket.setTcpNoDelay(true);
            out = new BufferedOutputStream(socket.getOutputStream(), 64 * 1024);
            in = new BufferedInputStream(socket.getInputStream(), 64 * 1024);
        }

        void send(String... args) throws IOException {
            StringBuilder sb = new StringBuilder(128);
            sb.append('*').append(args.length).append("\r\n");
            for (String a : args) {
                byte[] b = a.getBytes(StandardCharsets.UTF_8);
                sb.append('$').append(b.length).append("\r\n").append(a).append("\r\n");
            }
            out.write(sb.toString().getBytes(StandardCharsets.UTF_8));
            out.flush();
        }

        private String line() throws IOException {
            StringBuilder sb = new StringBuilder();
            int c;
            while ((c = in.read()) != -1) {
                if (c == '\r') {
                    if (in.read() != '\n') throw new IOException("Malformed CRLF");
                    return sb.toString();
                }
                sb.append((char) c);
            }
            throw new IOException("Unexpected EOF");
        }

        Object read() throws IOException {
            int t = in.read();
            if (t == -1) throw new IOException("Unexpected EOF");
            switch (t) {
                case '+': return line();
                case '-': throw new IOException("Redis error: " + line());
                case ':': return Long.parseLong(line());
                case '$': {
                    int n = Integer.parseInt(line());
                    if (n < 0) return null;
                    byte[] data = in.readNBytes(n);
                    if (data.length != n) throw new IOException("Unexpected EOF in bulk");
                    if (in.read() != '\r' || in.read() != '\n') throw new IOException("Bad bulk CRLF");
                    return new String(data, StandardCharsets.UTF_8);
                }
                case '*': {
                    int n = Integer.parseInt(line());
                    List<Object> list = new ArrayList<>(n);
                    for (int i = 0; i < n; i++) list.add(read());
                    return list;
                }
                default:
                    throw new IOException("Unknown RESP type: " + (char) t);
            }
        }

        long incr(String key) throws IOException {
            send("INCR", key);
            return (Long) read();
        }

        boolean expire(String key, int seconds) throws IOException {
            send("EXPIRE", key, String.valueOf(seconds));
            return ((Long) read()) == 1L;
        }

        Object get(String key) throws IOException {
            send("GET", key);
            return read();
        }

        long ttl(String key) throws IOException {
            send("TTL", key);
            return (Long) read();
        }

        long del(String... keys) throws IOException {
            String[] cmd = new String[keys.length + 1];
            cmd[0] = "DEL";
            System.arraycopy(keys, 0, cmd, 1, keys.length);
            send(cmd);
            return (Long) read();
        }

        String info(String section) throws IOException {
            send("INFO", section);
            return (String) read();
        }

        @Override
        public void close() throws IOException {
            socket.close();
        }
    }

    public static void main(String[] args) throws Exception {
        String host = args.length > 0 ? args[0] : "127.0.0.1";
        int port = args.length > 1 ? Integer.parseInt(args[1]) : 6379;
        int threads = args.length > 2 ? Integer.parseInt(args[2]) : 8;
        int perThread = args.length > 3 ? Integer.parseInt(args[3]) : 3000;
        int users = args.length > 4 ? Integer.parseInt(args[4]) : 20;
        int limit = args.length > 5 ? Integer.parseInt(args[5]) : 100;
        int windowSec = args.length > 6 ? Integer.parseInt(args[6]) : 20;

        long totalRequests = (long) threads * perThread;
        AtomicLong allowed = new AtomicLong();
        AtomicLong blocked = new AtomicLong();
        AtomicLong errors = new AtomicLong();
        AtomicLong[] perUserAllowed = new AtomicLong[users];
        for (int i = 0; i < users; i++) perUserAllowed[i] = new AtomicLong();
        long[][] latencies = new long[threads][perThread];

        // Clean only our own keys (idempotent reruns)
        try (Resp clean = new Resp(host, port)) {
            String[] keys = new String[users];
            for (int u = 0; u < users; u++) keys[u] = "rl:u:" + u;
            clean.del(keys);
        }

        System.out.println("=== Rate limiter load test: INCR + EXPIRE ===");
        System.out.printf("target=%s:%d  threads=%d  req/thread=%d  total=%d  users=%d  limit=%d/%ds%n",
                host, port, threads, perThread, totalRequests, users, limit, windowSec);

        long t0 = System.nanoTime();
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);
        for (int t = 0; t < threads; t++) {
            final int tid = t;
            new Thread(() -> {
                try (Resp r = new Resp(host, port)) {
                    SplittableRandom rnd = new SplittableRandom(1000L + tid);
                    start.await();
                    for (int i = 0; i < perThread; i++) {
                        int u = rnd.nextInt(users);
                        String key = "rl:u:" + u;
                        long ns = System.nanoTime();
                        long cnt = r.incr(key);
                        if (cnt == 1L) r.expire(key, windowSec);
                        latencies[tid][i] = System.nanoTime() - ns;
                        if (cnt <= limit) {
                            allowed.incrementAndGet();
                            perUserAllowed[u].incrementAndGet();
                        } else {
                            blocked.incrementAndGet();
                        }
                    }
                } catch (Exception e) {
                    errors.incrementAndGet();
                    System.err.println("worker " + tid + " failed: " + e);
                } finally {
                    done.countDown();
                }
            }, "load-" + tid).start();
        }
        start.countDown();
        done.await();
        long elapsedMs = (System.nanoTime() - t0) / 1_000_000;

        long[] all = new long[threads * perThread];
        for (int t = 0; t < threads; t++) {
            System.arraycopy(latencies[t], 0, all, t * perThread, perThread);
        }
        Arrays.sort(all);
        long expectedAllowed = (long) users * limit;

        System.out.println("------------------------------------------------------------");
        System.out.printf("  total requests       : %d%n", totalRequests);
        System.out.printf("  ALLOWED (<= limit)   : %d  (expected %d)%n", allowed.get(), expectedAllowed);
        System.out.printf("  BLOCKED (> limit)    : %d%n", blocked.get());
        System.out.printf("  errors               : %d%n", errors.get());
        System.out.printf("  elapsed              : %d ms  (%.0f req/s)%n",
                elapsedMs, totalRequests * 1000.0 / Math.max(1, elapsedMs));
        System.out.printf("  latency p50 / p95 / p99: %.2f / %.2f / %.2f ms%n",
                all[(int) (all.length * 0.50)] / 1e6,
                all[(int) (all.length * 0.95)] / 1e6,
                all[(int) (all.length * 0.99)] / 1e6);
        System.out.println("------------------------------------------------------------");
        System.out.println("  Key verification (GET + TTL, first 8 users):");

        try (Resp r = new Resp(host, port)) {
            for (int u = 0; u < Math.min(8, users); u++) {
                String key = "rl:u:" + u;
                System.out.printf("    %-8s GET=%-5s TTL=%-4ds allowed=%d%n",
                        key, r.get(key), r.ttl(key), perUserAllowed[u].get());
            }
            printInfo("stats", r.info("stats"),
                    "total_commands_processed", "instantaneous_ops_per_sec",
                    "keyspace_hits", "keyspace_misses", "evicted_keys", "expired_keys");
            printInfo("persistence", r.info("persistence"),
                    "aof_enabled", "aof_last_write_status", "aof_current_size");
        }
        System.out.println("============================================================");
        if (errors.get() != 0 || allowed.get() != expectedAllowed) {
            System.exit(1);
        }
    }

    private static void printInfo(String section, String text, String... fields) {
        Map<String, String> m = new LinkedHashMap<>();
        for (String line : text.split("\r?\n")) {
            int i = line.indexOf(':');
            if (i > 0) m.put(line.substring(0, i), line.substring(i + 1));
        }
        System.out.println("  INFO " + section + ":");
        for (String f : fields) {
            System.out.printf("    %-28s %s%n", f, m.getOrDefault(f, "n/a"));
        }
    }
}
