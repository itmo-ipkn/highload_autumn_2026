package itmo.highload.events;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.serialization.StringSerializer;

import java.sql.Connection;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

public final class Producer {
    private static final String[] TYPES = {"page_view", "add_to_cart", "purchase"};
    private static final int USERS_PER_POD = 4;
    private static final int BURST = 8;
    private final int pod;
    private final String mode;
    private final Connection db;
    private long ordinal;
    private Event pending;

    Producer(int pod, String mode, Connection db) throws Exception {
        this.pod = pod;
        this.mode = mode;
        this.db = db;
        // A session lock prevents two instances from taking over the same user range.
        try (var lock = db.prepareStatement("SELECT pg_try_advisory_lock(?)")) {
            lock.setLong(1, -pod);
            try (var rs = lock.executeQuery()) {
                rs.next();
                if (!rs.getBoolean(1)) throw new IllegalStateException("Producer pod already active: " + pod);
            }
        }
        try (var st = db.prepareStatement("""
                SELECT ordinal, pending, key_mode FROM produced
                WHERE pod_id=? ORDER BY ordinal DESC LIMIT 1
                """)) {
            st.setInt(1, pod);
            try (var rows = st.executeQuery()) {
                if (rows.next()) {
                    ordinal = rows.getLong(1);
                    if (rows.getString(2) != null) {
                        if (!mode.equals(rows.getString(3))) throw new IllegalStateException("Resume pending event in original key mode");
                        pending = Event.decode(rows.getString(2));
                    }
                }
            }
        }
    }

    private Event next() throws Exception {
        if (pending != null) return pending;
        long index = ordinal++;
        long user = pod + 3 * ((index / BURST) % USERS_PER_POD);
        long seq = index / (USERS_PER_POD * BURST) * BURST + index % BURST + 1;
        Event event = new Event(UUID.randomUUID(), user, TYPES[(int)(index % TYPES.length)], seq,
                Instant.now().toString(), Event.JSON.createObjectNode()
                        .put("producer", pod).put("poison", ordinal % 50 == 0));
        try (var st = db.prepareStatement("""
                INSERT INTO produced(pod_id, ordinal, user_id, seq, event_id, key_mode, pending)
                VALUES (?,?,?,?,?,?,?)
                """)) {
            st.setInt(1, pod);
            st.setLong(2, ordinal);
            st.setLong(3, user);
            st.setLong(4, seq);
            st.setObject(5, event.event_id());
            st.setString(6, mode);
            st.setString(7, event.encode());
            st.executeUpdate();
        }
        pending = event;
        return event;
    }

    private void publish(KafkaProducer<String,String> kafka) throws Exception {
        Event e = next();
        String key = mode.equals("user_id") ? Long.toString(e.user_id()) : null;
        try {
            var sent = kafka.send(new ProducerRecord<>("events", key, e.encode()));
            while (true) {
                try {
                    sent.get(3, TimeUnit.SECONDS);
                    break;
                } catch (TimeoutException timeout) {
                    System.err.printf("Waiting for acks=all: pod=%d user=%d seq=%d%n", pod, e.user_id(), e.seq());
                }
            }
        } catch (ExecutionException | KafkaException error) {
            System.err.printf("Send failed, retaining event_id=%s: %s%n", e.event_id(), error);
            Thread.sleep(400);
            return;
        }
        try (var st = db.prepareStatement("UPDATE produced SET pending=NULL WHERE pod_id=? AND ordinal=?")) {
            st.setInt(1, pod);
            st.setLong(2, ordinal);
            if (st.executeUpdate() != 1) throw new IllegalStateException("Lost producer state");
        }
        pending = null;
        if (ordinal % 100 == 0) System.out.printf("pod=%d published=%d key_mode=%s%n", pod, ordinal, mode);
    }

    public static void main(String[] args) throws Exception {
        int pod = Integer.parseInt(Config.value("POD_ID"));
        int rate = Integer.parseInt(Config.value("RATE_PER_POD"));
        long limit = Long.parseLong(System.getenv().getOrDefault("EVENTS_PER_POD", "0"));
        String mode = Config.value("KEY_MODE");
        if (pod < 1 || pod > 3 || rate <= 0 || limit < 0 || !(mode.equals("user_id") || mode.equals("none"))) {
            throw new IllegalArgumentException("Invalid POD_ID, RATE_PER_POD, EVENTS_PER_POD or KEY_MODE");
        }
        var p = Config.writer("producer");
        p.setProperty("batch.size", "512");
        p.setProperty("linger.ms", "0");
        var running = new AtomicBoolean(true);
        var closed = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> Config.stop(running, closed)));
        try (var db = Sink.open();
             var kafka = new KafkaProducer<>(p, new StringSerializer(), new StringSerializer())) {
            var source = new Producer(pod, mode, db);
            long start = source.ordinal;
            long nextTick = System.nanoTime();
            while (running.get() && (limit == 0 || source.ordinal - start < limit || source.pending != null)) {
                source.publish(kafka);
                nextTick = Math.max(System.nanoTime(), nextTick + 1_000_000_000L / rate);
                TimeUnit.NANOSECONDS.sleep(nextTick - System.nanoTime());
            }
            kafka.flush();
            System.out.printf("Stopped pod=%d ordinal=%d pending=%s%n", pod, source.ordinal, source.pending != null);
        } finally {
            closed.countDown();
        }
    }
}
