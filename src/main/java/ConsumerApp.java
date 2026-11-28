import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Consumer with manual offsets, idempotent sink writes and a dead letter topic for poison events.
 */
public final class ConsumerApp {
    private static final Logger log = LoggerFactory.getLogger(ConsumerApp.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();

    public static void main(String[] args) throws Exception {
        String instanceId = env("INSTANCE_ID", "consumer-1");
        String bootstrap = env("BOOTSTRAP_SERVERS", "localhost:9092");
        String topic = env("TOPIC", "events");
        String dltTopic = env("DLT_TOPIC", "events.dlt");
        String groupId = env("GROUP_ID", "events-processor");
        String dbUrl = env("DB_URL", "jdbc:postgresql://localhost:5432/events");
        String dbUser = env("DB_USER", "events");
        String dbPassword = env("DB_PASSWORD", "events");
        int processingDelayMs = Integer.parseInt(env("PROCESSING_DELAY_MS", "25"));
        int maxAttempts = Integer.parseInt(env("MAX_ATTEMPTS", "3"));

        // Deliberately: earliest = no data loss on a fresh group / after retention-free restarts.
        // Offsets are committed manually only after a successful write, so replay is safe.
        Properties consumerProps = new Properties();
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        consumerProps.put(ConsumerConfig.CLIENT_ID_CONFIG, instanceId);
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringDeserializer");
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringDeserializer");
        consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 10);
        consumerProps.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 300_000);
        consumerProps.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 15_000);
        consumerProps.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, 3_000);

        Properties dltProps = new Properties();
        dltProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        dltProps.put(ProducerConfig.CLIENT_ID_CONFIG, instanceId + "-dlt");
        dltProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringSerializer");
        dltProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringSerializer");
        dltProps.put(ProducerConfig.ACKS_CONFIG, "all");
        dltProps.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);

        Connection sink = connect(dbUrl, dbUser, dbPassword);
        log.info("sink connected");

        KafkaProducer<String, String> dltProducer = new KafkaProducer<>(dltProps);
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps);

        // Offsets that are already durably written; flushed to Kafka before partitions are revoked.
        Map<TopicPartition, OffsetAndMetadata> pending = new HashMap<>();

        consumer.subscribe(Collections.singletonList(topic), new ConsumerRebalanceListener() {
            @Override
            public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                Map<TopicPartition, OffsetAndMetadata> toCommit = new HashMap<>();
                for (TopicPartition tp : partitions) {
                    OffsetAndMetadata offset = pending.remove(tp);
                    if (offset != null) {
                        toCommit.put(tp, offset);
                    }
                }
                if (!toCommit.isEmpty()) {
                    try {
                        consumer.commitSync(toCommit);
                        log.info("pre-rebalance commit {}", toCommit);
                    } catch (Exception e) {
                        log.error("pre-rebalance commit failed", e);
                    }
                }
                log.info("partitions revoked: {}", partitions);
            }

            @Override
            public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                log.info("partitions assigned: {}", partitions);
            }
        });

        AtomicBoolean running = new AtomicBoolean(true);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("SIGTERM received: finishing current poll");
            running.set(false);
        }));

        log.info("started instance={} group={} topic={} dlt={} delayMs={} attempts={}",
                instanceId, groupId, topic, dltTopic, processingDelayMs, maxAttempts);

        while (running.get()) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
            for (ConsumerRecord<String, String> record : records) {
                TopicPartition tp = new TopicPartition(record.topic(), record.partition());
                try {
                    JsonNode event = MAPPER.readTree(record.value());
                    String eventId = event.path("event_id").asText();
                    boolean poison = event.path("payload").path("poison").asBoolean(false);

                    RuntimeException failure = null;
                    for (int attempt = 1; attempt <= maxAttempts; attempt++) {
                        try {
                            applyDelay(processingDelayMs);
                            if (poison) {
                                throw new PoisonEventException("poison event: " + eventId);
                            }
                            boolean inserted = writeToSink(sink, instanceId, event, record);
                            if (!inserted) {
                                log.info("duplicate dropped event_id={}", eventId);
                            }
                            failure = null;
                            break;
                        } catch (PoisonEventException e) {
                            failure = e;
                            log.warn("processing failed event_id={} attempt={}/{} partition={} offset={}: {}",
                                    eventId, attempt, maxAttempts, record.partition(), record.offset(),
                                    e.getMessage());
                        }
                    }

                    if (failure != null) {
                        sendToDlt(dltProducer, dltTopic, record, failure, maxAttempts);
                        log.warn("event_id={} -> DLT {}@{}-{} after {} attempts",
                                eventId, dltTopic, record.partition(), record.offset(), maxAttempts);
                    }

                    OffsetAndMetadata next = new OffsetAndMetadata(record.offset() + 1);
                    consumer.commitSync(Collections.singletonMap(tp, next));
                    pending.put(tp, next);
                    log.info("committed event_id={} {}-{}@{}",
                            eventId, record.topic(), record.partition(), record.offset());
                } catch (Exception e) {
                    // Do not advance: rewind to this record and retry on the next poll.
                    log.error("processing failed, no offset commit for {}-{}@{}",
                            record.topic(), record.partition(), record.offset(), e);
                    consumer.seek(tp, record.offset());
                    break;
                }
            }
        }

        if (!pending.isEmpty()) {
            try {
                consumer.commitSync(pending);
                log.info("final commit {}", pending);
            } catch (Exception e) {
                log.error("final commit failed", e);
            }
        }
        consumer.close(Duration.ofSeconds(10));
        dltProducer.flush();
        dltProducer.close(Duration.ofSeconds(10));
        sink.close();
        log.info("consumer closed");
    }

    private static void applyDelay(int delayMs) throws InterruptedException {
        if (delayMs > 0) Thread.sleep(delayMs);
    }

    /** Raised by the processing step itself; only poison events trigger it. */
    private static final class PoisonEventException extends RuntimeException {
        PoisonEventException(String message) {
            super(message);
        }
    }

    private static void sendToDlt(KafkaProducer<String, String> producer, String dltTopic,
                                  ConsumerRecord<String, String> record, Exception cause,
                                  int attempts) throws Exception {
        ProducerRecord<String, String> dlt = new ProducerRecord<>(dltTopic, record.key(), record.value());
        dlt.headers().add(new RecordHeader("dlt.reason",
                String.valueOf(cause.getMessage()).getBytes(StandardCharsets.UTF_8)));
        dlt.headers().add(new RecordHeader("dlt.source.topic",
                record.topic().getBytes(StandardCharsets.UTF_8)));
        dlt.headers().add(new RecordHeader("dlt.source.partition",
                String.valueOf(record.partition()).getBytes(StandardCharsets.UTF_8)));
        dlt.headers().add(new RecordHeader("dlt.source.offset",
                String.valueOf(record.offset()).getBytes(StandardCharsets.UTF_8)));
        dlt.headers().add(new RecordHeader("dlt.attempts",
                String.valueOf(attempts).getBytes(StandardCharsets.UTF_8)));
        producer.send(dlt).get(30, java.util.concurrent.TimeUnit.SECONDS);
    }

    private static boolean writeToSink(Connection connection, String instanceId,
                                       JsonNode event, ConsumerRecord<String, String> record) throws SQLException {
        String sql = "INSERT INTO processed_events (event_id, user_id, seq, consumer_id, topic, partition, \"offset\") "
                + "VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT (event_id) DO NOTHING";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, event.path("event_id").asText());
            statement.setString(2, event.path("user_id").asText());
            statement.setLong(3, event.path("seq").asLong());
            statement.setString(4, instanceId);
            statement.setString(5, record.topic());
            statement.setInt(6, record.partition());
            statement.setLong(7, record.offset());
            int inserted = statement.executeUpdate();
            if (inserted == 0) {
                try (PreparedStatement counter = connection.prepareStatement(
                        "UPDATE counters SET value = value + 1 WHERE name = 'duplicate_drops'")) {
                    counter.executeUpdate();
                }
            }
            return inserted == 1;
        }
    }

    private static Connection connect(String url, String user, String password) throws InterruptedException {
        for (int attempt = 1; ; attempt++) {
            try {
                return DriverManager.getConnection(url, user, password);
            } catch (SQLException e) {
                log.warn("DB not ready (attempt {}), retrying in 2s: {}", attempt, e.getMessage());
                Thread.sleep(2000);
            }
        }
    }

    private static String env(String name, String defaultValue) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? defaultValue : value;
    }
}
