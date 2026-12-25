package itmo.highload.tools;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Arrays;
import java.util.Locale;
import java.util.concurrent.TimeUnit;

public final class Load {
    private static final HttpClient HTTP = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
    private static final ObjectMapper JSON = new ObjectMapper();

    private final String base;
    private long itemId;
    private int step;

    private Load(String base) {
        this.base = base + "/items";
    }

    // Each pod owns its in-memory IDs. Four of every 100 requests intentionally fail.
    private int request() throws Exception {
        int n = step++ % 100;
        boolean create = itemId == 0 || n % 10 == 0;
        String method = create ? "POST" : n % 2 == 0 ? "PUT" : "GET";
        boolean missing = !create && (n == 25 || n == 52);
        boolean invalid = n == 20 || n == 78;
        URI uri = URI.create(create ? base : base + "/" + (missing ? -1 : itemId));
        var body = method.equals("GET") ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofString(invalid ? "{\"name\":\"\"}" : "{\"name\":\"book\"}");
        var request = HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(3))
                .header("Content-Type","application/json").method(method,body).build();
        var reply = HTTP.send(request, HttpResponse.BodyHandlers.ofString());
        int status = reply.statusCode();
        if (create && status == 201) itemId = JSON.readTree(reply.body()).get("id").asLong();
        if (status != (invalid ? 400 : missing ? 404 : create ? 201 : 200)) {
            System.err.printf("%s %s unexpected HTTP %d%n", method, uri, status);
            if (!missing && status == 404) itemId = 0;
        }
        return status;
    }

    public static void main(String[] args) throws Exception {
        Load[] pods = Arrays.stream(System.getenv("APP_URLS").split(",")).map(Load::new).toArray(Load[]::new);
        long start = System.nanoTime(), next = start, report = start;
        int index = 0, sent = 0, errors = 0, failed = 0;
        while (!Thread.currentThread().isInterrupted()) {
            double elapsed = (System.nanoTime() - start) / 1e9;
            double target = 4 + 26 * Math.min(1, elapsed / 120);
            Load pod = pods[index];
            index = (index + 1) % pods.length;
            try {
                if (pod.request() >= 400) errors++;
                sent++;
            } catch (java.io.IOException e) {
                failed++;
                System.err.println(pod.base + ": " + e);
            }
            long now = System.nanoTime();
            if (now - report >= 10_000_000_000L) {
                System.out.printf(Locale.ROOT, "target=%.1f total=%.1f rps responses=%d errors=%d network=%d%n",
                        target, sent * 1e9 / (now - report), sent, errors, failed);
                report = now;
                sent = errors = failed = 0;
            }
            next = Math.max(now, next + (long)(1e9 / target));
            TimeUnit.NANOSECONDS.sleep(next - now);
        }
    }
}
