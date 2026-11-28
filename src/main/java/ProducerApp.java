import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Synthetic producer. One pod owns a fixed set of user_id values, therefore seq per user
 * is unambiguous. Poison events are every 50th event of a user (2%).
 */
public final class ProducerApp {
    private static final Logger log = LoggerFactory.getLogger(ProducerApp.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();

    public static void main(String[] args) throws Exception {
        String instanceId = env("INSTANCE_ID", "producer-1");
        String bootstrap = env("BOOTSTRAP_SERVERS", "localhost:9092");
        String topic = env("TOPIC", "events");
        String keyMode = env("KEY_MODE", "user_id");
        if (!"user_id".equalsIgnoreCase(keyMode) && !"none".equalsIgnoreCase(keyMode)) {
            throw new IllegalArgumentException("KEY_MODE must be user_id or none, got: " + keyMode);
        }
        int rate = Integer.parseInt(env("EVENTS_PER_SECOND", "20"));
        int usersPerProducer = Integer.parseInt(env("USERS_PER_PRODUCER", "10"));
        long durationSeconds = Long.parseLong(env("PRODUCER_DURATION_SECONDS", "0"));
        int instanceIndex = Integer.parseInt(instanceId.replaceAll("\\D+", ""));

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ProducerConfig.CLIENT_ID_CONFIG, instanceId);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringSerializer");
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringSerializer");
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 20);
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 60_000);

        Connection state = connectState(env("DB_URL", "jdbc:postgresql://localhost:5432/events"),
                env("DB_USER", "events"), env("DB_PASSWORD", "events"));
        KafkaProducer<String, String> producer = new KafkaProducer<>(props);
        AtomicBoolean running = new AtomicBoolean(true);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("SIGTERM received: stop generating, flush buffered records");
            running.set(false);
        }));

        log.info("started instance={} keyMode={} rate={}/s users={} topic={}",
                instanceId, keyMode, rate, usersPerProducer, topic);

        PreparedStatement nextSeq = state.prepareStatement(
                "INSERT INTO producer_state (user_id, last_seq) VALUES (?, 1) "
                        + "ON CONFLICT (user_id) DO UPDATE SET last_seq = producer_state.last_seq + 1 "
                        + "RETURNING last_seq");

        long startNanos = System.nanoTime();
        long intervalNanos = 1_000_000_000L / Math.max(rate, 1);
        long emitted = 0;

        while (running.get()) {
            if (durationSeconds > 0 && System.nanoTime() - startNanos >= durationSeconds * 1_000_000_000L) {
                log.info("duration limit reached, stopping");
                break;
            }

            int userIndex = (int) (emitted % usersPerProducer);
            String userId = "u-" + instanceIndex + "-" + userIndex;
            long seq = nextSequence(nextSeq, userId);
            boolean poison = seq % 50 == 0;

            ObjectNode payload = MAPPER.createObjectNode();
            payload.put("source", instanceId);
            payload.put("poison", poison);
            payload.put("note", poison ? "poison: consumer must fail" : "regular synthetic event");

            ObjectNode event = MAPPER.createObjectNode();
            event.put("event_id", UUID.randomUUID().toString());
            event.put("user_id", userId);
            event.put("type", typeFor(seq));
            event.put("seq", seq);
            event.put("produced_at", java.time.Instant.now().toString());
            event.set("payload", payload);

            String key = "none".equalsIgnoreCase(keyMode) ? null : userId;
            ProducerRecord<String, String> record =
                    new ProducerRecord<>(topic, null, key, event.toString());

            producer.send(record, (metadata, exception) -> {
                if (exception != null) {
                    // Errors are never swallowed silently.
                    log.error("send failed event_id={} user={} seq={}",
                            event.get("event_id").asText(), userId, seq, exception);
                } else {
                    log.debug("sent event_id={} to {}-{}@{}",
                            event.get("event_id").asText(),
                            metadata.topic(), metadata.partition(), metadata.offset());
                }
            });

            emitted++;
            long sleepNanos = startNanos + emitted * intervalNanos - System.nanoTime();
            if (sleepNanos > 0) {
                try {
                    Thread.sleep(sleepNanos / 1_000_000L, (int) (sleepNanos % 1_000_000L));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }

        log.info("flushing producer (sent={})", emitted);
        producer.flush();
        producer.close(Duration.ofSeconds(30));
        nextSeq.close();
        state.close();
        log.info("producer closed");
    }

    private static long nextSequence(PreparedStatement statement, String userId) throws SQLException {
        statement.setString(1, userId);
        try (ResultSet rs = statement.executeQuery()) {
            rs.next();
            return rs.getLong(1);
        }
    }

    private static Connection connectState(String url, String user, String password) throws InterruptedException {
        for (int attempt = 1; ; attempt++) {
            try {
                return DriverManager.getConnection(url, user, password);
            } catch (SQLException e) {
                log.warn("DB not ready (attempt {}), retrying in 2s: {}", attempt, e.getMessage());
                Thread.sleep(2000);
            }
        }
    }

    private static String typeFor(long seq) {
        if (seq % 10 == 0) return "purchase";
        if (seq % 5 == 0) return "add_to_cart";
        return "page_view";
    }

    private static String env(String name, String defaultValue) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? defaultValue : value;
    }
}
