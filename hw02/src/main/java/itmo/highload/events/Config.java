package itmo.highload.events;

import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

final class Config {
    static String value(String key) {
        String result = System.getenv(key);
        if (result == null || result.isBlank()) {
            throw new IllegalArgumentException("Set " + key + " in .env or Compose");
        }
        return result;
    }

    static Properties kafka(String role) {
        Properties p = new Properties();
        p.setProperty("bootstrap.servers", value("BOOTSTRAP_SERVERS"));
        p.setProperty("client.id", role + "-" + value("POD_ID"));
        return p;
    }

    static Properties writer(String role) {
        var p = kafka(role);
        p.setProperty("acks", "all");
        p.setProperty("enable.idempotence", "true");
        p.setProperty("request.timeout.ms", "6000");
        p.setProperty("delivery.timeout.ms", "20000");
        p.setProperty("max.block.ms", "6000");
        p.setProperty("retry.backoff.ms", "300");
        return p;
    }

    static void stop(AtomicBoolean running, CountDownLatch closed) {
        running.set(false);
        try {
            if (!closed.await(40, TimeUnit.SECONDS)) System.err.println("Shutdown timeout");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
