package itmo.highload.events;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;

public final class Consumer implements ConsumerRebalanceListener {
    private final KafkaConsumer<String,String> kafka;
    private final KafkaProducer<String,String> dlt;
    private final Connection db;
    private final String pod = Config.value("POD_ID");
    private final int delay = Integer.parseInt(Config.value("PROCESSING_DELAY_MS"));
    private final Map<TopicPartition,OffsetAndMetadata> ready = new HashMap<>();
    private final Set<TopicPartition> first = new HashSet<>();

    private Consumer(KafkaConsumer<String,String> kafka, KafkaProducer<String,String> dlt, Connection db) {
        this.kafka = kafka;
        this.dlt = dlt;
        this.db = db;
        if (delay < 0) throw new IllegalArgumentException("Invalid PROCESSING_DELAY_MS");
    }

    private void commit(Collection<TopicPartition> parts, String reason) {
        var offsets = new HashMap<>(ready);
        offsets.keySet().retainAll(parts);
        if (offsets.isEmpty()) return;
        kafka.commitSync(offsets, Duration.ofSeconds(10));
        offsets.forEach((tp, offset) -> {
            ready.remove(tp);
            System.out.printf("commit pod=%s partition=%d next=%d reason=%s%n",
                    pod, tp.partition(), offset.offset(), reason);
        });
    }

    @Override public void onPartitionsRevoked(Collection<TopicPartition> parts) {
        try {
            commit(parts, "revoked");
        } finally {
            ready.keySet().removeAll(parts);
            first.removeAll(parts);
        }
    }

    @Override public void onPartitionsLost(Collection<TopicPartition> parts) {
        ready.keySet().removeAll(parts);
        first.removeAll(parts);
        System.err.printf("lost pod=%s partitions=%s%n", pod, parts);
    }

    @Override public void onPartitionsAssigned(Collection<TopicPartition> parts) {
        first.addAll(parts);
        System.out.printf("assigned pod=%s partitions=%s%n", pod, parts);
    }

    private static void header(ProducerRecord<String,String> message, String name, Object value) {
        message.headers().add(name, value.toString().getBytes(StandardCharsets.UTF_8));
    }

    private void process(ConsumerRecord<String,String> record) throws Exception {
        for (int attempt = 1; attempt <= 3; attempt++) {
            Thread.sleep(delay);
            Event e;
            try {
                e = Event.decode(record.value());
                if (e.payload().path("poison").asBoolean()) throw new IOException("poison flag");
            } catch (IOException badEvent) {
                System.out.printf("rejected partition=%d offset=%d attempt=%d reason=%s%n",
                        record.partition(), record.offset(), attempt, badEvent.getMessage());
                if (attempt < 3) continue;
                var dead = new ProducerRecord<>("events.dlt", record.partition(), record.key(), record.value());
                header(dead, "reason", badEvent.getMessage());
                header(dead, "original-topic", record.topic());
                header(dead, "original-partition", record.partition());
                header(dead, "original-offset", record.offset());
                header(dead, "attempts", attempt);
                var ack = dlt.send(dead).get();
                System.out.printf("DLT partition=%d offset=%d source=%d%n",
                        ack.partition(), ack.offset(), record.offset());
                return;
            }
            // Database failures are transient infrastructure errors, not poison messages.
            if (!Sink.save(db, e, record, pod)) {
                System.out.printf("duplicate user=%d seq=%d partition=%d offset=%d%n",
                        e.user_id(), e.seq(), record.partition(), record.offset());
            }
            return;
        }
    }

    private void consume(AtomicBoolean running) throws Exception {
        kafka.subscribe(List.of("events"), this);
        long last = System.nanoTime();
        while (running.get()) {
            var batch = kafka.poll(Duration.ofMillis(200));
            for (var record : batch) {
                if (!running.get()) break;
                var tp = new TopicPartition(record.topic(), record.partition());
                process(record);
                if (first.remove(tp)) {
                    System.out.printf("resume pod=%s partition=%d first_offset=%d%n", pod, tp.partition(), record.offset());
                }
                ready.put(tp, new OffsetAndMetadata(record.offset() + 1));
            }
            // Commit only processed offsets. poll() may already have fetched later records.
            if (System.nanoTime() - last >= 1_000_000_000L) {
                commit(ready.keySet(), "periodic");
                last = System.nanoTime();
            }
        }
        commit(ready.keySet(), "shutdown");
    }

    public static void main(String[] args) throws Exception {
        var props = Config.kafka("consumer");
        props.setProperty("group.id", "events-processor");
        props.setProperty("enable.auto.commit", "false");
        props.setProperty("auto.offset.reset", Config.value("AUTO_OFFSET_RESET"));
        props.setProperty("session.timeout.ms", "9000");
        props.setProperty("heartbeat.interval.ms", "2500");
        props.setProperty("max.poll.records", "16");
        var running = new AtomicBoolean(true);
        var closed = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> Config.stop(running, closed)));
        try {
            while (running.get()) {
                try (var db = Sink.open();
                     var dlt = new KafkaProducer<>(Config.writer("dead-letter"), new StringSerializer(), new StringSerializer());
                     var kafka = new KafkaConsumer<>(props, new StringDeserializer(), new StringDeserializer())) {
                    new Consumer(kafka, dlt, db).consume(running);
                } catch (Exception failure) {
                    // Rejoin from the last committed offsets. Uncommitted successes may be delivered twice.
                    System.err.println("Restarting consumer after processing error: " + failure);
                    if (running.get()) Thread.sleep(1000);
                }
            }
        } finally {
            closed.countDown();
        }
    }
}
