package ru.itmo.highload.verify;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import ru.itmo.highload.event.Event;
import ru.itmo.highload.event.EventCodec;

final class DeadLetterReader implements AutoCloseable {
    private final KafkaConsumer<String, String> consumer;
    private final Admin admin;
    private final EventCodec codec;

    DeadLetterReader(List<String> bootstrapServers, EventCodec codec) {
        Properties config = new Properties();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, String.join(",", bootstrapServers));
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        config.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, false);
        config.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 15000);
        config.put(ConsumerConfig.CLIENT_ID_CONFIG, "homework-verify-reader");
        consumer = new KafkaConsumer<>(config);
        admin = Admin.create(Map.of("bootstrap.servers", String.join(",", bootstrapServers),
                "default.api.timeout.ms", 15000, "request.timeout.ms", 10000));
        this.codec = codec;
    }

    List<Event> read() {
        List<TopicPartition> partitions = partitions("events.dlt");
        Map<TopicPartition, Long> starts = consumer.beginningOffsets(partitions);
        if (starts.values().stream().anyMatch(offset -> offset != 0)) {
            throw new IllegalStateException("DLT retention removed records: a complete audit is impossible");
        }
        consumer.assign(partitions);
        starts.forEach(consumer::seek);
        Map<TopicPartition, Long> ends = consumer.endOffsets(partitions);
        List<Event> events = new ArrayList<>();
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (partitions.stream().anyMatch(partition -> consumer.position(partition) < ends.get(partition))) {
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException("Timed out reading the DLT snapshot");
            }
            for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(500))) {
                if (record.offset() >= ends.get(new TopicPartition(record.topic(), record.partition()))) {
                    continue;
                }
                if (!header(record, "original-topic").equals("events")
                        || Integer.parseInt(header(record, "original-partition")) != record.partition()
                        || Long.parseLong(header(record, "original-offset")) < 0
                        || header(record, "error-reason").isBlank()) {
                    throw new IllegalStateException("Invalid DLT origin/error headers at " + record.partition() + ":" + record.offset());
                }
                events.add(codec.decode(record.value()));
            }
        }
        return events;
    }

    long lag() throws Exception {
        Map<TopicPartition, Long> ends = consumer.endOffsets(partitions("events"));
        var committed = admin.listConsumerGroupOffsets("events-processor")
                .partitionsToOffsetAndMetadata().get(15, TimeUnit.SECONDS);
        return ends.entrySet().stream().mapToLong(entry -> {
            var offset = committed.get(entry.getKey());
            return Math.max(0, entry.getValue() - (offset == null ? 0 : offset.offset()));
        }).sum();
    }

    private List<TopicPartition> partitions(String topic) {
        var partitions = consumer.partitionsFor(topic).stream()
                .map(info -> new TopicPartition(topic, info.partition())).toList();
        if (partitions.size() != 3) {
            throw new IllegalStateException("Expected 3 partitions in " + topic + ", found " + partitions.size());
        }
        return partitions;
    }

    private String header(ConsumerRecord<?, ?> record, String name) {
        var header = record.headers().lastHeader(name);
        if (header == null || header.value() == null) {
            throw new IllegalStateException("Missing DLT header: " + name);
        }
        return new String(header.value(), StandardCharsets.UTF_8);
    }

    @Override
    public void close() {
        consumer.close(Duration.ofSeconds(5));
        admin.close(Duration.ofSeconds(5));
    }
}
