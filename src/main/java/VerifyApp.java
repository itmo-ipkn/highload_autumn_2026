import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;

/** CLI check of seq coverage, dedup drops and sink write ordering. */
public final class VerifyApp {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    public static void main(String[] args) throws Exception {
        String bootstraps = env("BOOTSTRAP_SERVERS", "localhost:9092");
        String dbUrl = env("DB_URL", "jdbc:postgresql://localhost:5432/events");
        String dbUser = env("DB_USER", "events");
        String dbPassword = env("DB_PASSWORD", "events");

        List<ConsumerRecord<String, String>> source = readTopic("events", bootstraps);
        List<ConsumerRecord<String, String>> dlt = readTopic("events.dlt", bootstraps);

        Map<String, TreeSet<Long>> expectedSeq = new TreeMap<>();
        for (ConsumerRecord<String, String> record : source) {
            JsonNode event = MAPPER.readTree(record.value());
            expectedSeq.computeIfAbsent(event.path("user_id").asText(), k -> new TreeSet<>())
                    .add(event.path("seq").asLong());
        }

        Map<String, TreeSet<Long>> dltSeq = new TreeMap<>();
        Map<String, Integer> dltReasons = new TreeMap<>();
        for (ConsumerRecord<String, String> record : dlt) {
            JsonNode event = MAPPER.readTree(record.value());
            dltSeq.computeIfAbsent(event.path("user_id").asText(), k -> new TreeSet<>())
                    .add(event.path("seq").asLong());
            String reason = "unknown";
            for (Header header : record.headers()) {
                if ("dlt.reason".equals(header.key())) {
                    reason = new String(header.value(), java.nio.charset.StandardCharsets.UTF_8);
                }
            }
            String shortReason = reason.startsWith("poison event") ? "poison" : reason;
            dltReasons.merge(shortReason, 1, Integer::sum);
        }

        Map<String, List<SinkRow>> sinkRows = new TreeMap<>();
        long duplicates = 0;
        try (Connection connection = DriverManager.getConnection(dbUrl, dbUser, dbPassword);
             Statement statement = connection.createStatement()) {
            try (ResultSet rs = statement.executeQuery(
                    "SELECT user_id, seq, event_id, processed_at FROM processed_events "
                            + "ORDER BY processed_at, event_id")) {
                while (rs.next()) {
                    SinkRow row = new SinkRow(
                            rs.getString("user_id"),
                            rs.getLong("seq"),
                            rs.getString("event_id"),
                            rs.getObject("processed_at", OffsetDateTime.class));
                    sinkRows.computeIfAbsent(row.userId, k -> new ArrayList<>()).add(row);
                }
            }
            try (ResultSet rs = statement.executeQuery(
                    "SELECT value FROM counters WHERE name = 'duplicate_drops'")) {
                if (rs.next()) duplicates = rs.getLong(1);
            }
        }

        System.out.println();
        System.out.println("=== seq coverage (sink + DLT must cover every seq from events) ===");
        int usersWithGaps = 0;
        TreeSet<String> allUsers = new TreeSet<>(expectedSeq.keySet());
        allUsers.addAll(dltSeq.keySet());
        allUsers.addAll(sinkRows.keySet());
        for (String user : allUsers) {
            TreeSet<Long> sinkSeq = new TreeSet<>();
            for (SinkRow row : sinkRows.getOrDefault(user, List.of())) sinkSeq.add(row.seq);

            TreeSet<Long> missing = new TreeSet<>(expectedSeq.getOrDefault(user, new TreeSet<>()));
            missing.removeAll(sinkSeq);
            missing.removeAll(dltSeq.getOrDefault(user, new TreeSet<>()));
            if (!missing.isEmpty()) usersWithGaps++;

            System.out.printf("user=%-14s expected=%3d sink=%3d dlt=%2d missing=%-12s %s%n",
                    user,
                    expectedSeq.getOrDefault(user, new TreeSet<>()).size(),
                    sinkSeq.size(),
                    dltSeq.getOrDefault(user, new TreeSet<>()).size(),
                    missing.isEmpty() ? "[]" : missing.toString(),
                    missing.isEmpty() ? "OK" : "GAP");
        }

        System.out.println();
        System.out.printf("users=%d source_events=%d sink_events=%d dlt_events=%d users_with_gaps=%d%n",
                allUsers.size(), source.size(),
                sinkRows.values().stream().mapToLong(List::size).sum(), dlt.size(), usersWithGaps);
        System.out.printf("duplicate_drops=%d%n", duplicates);
        System.out.printf("dlt_reasons=%s%n", dltReasons);

        System.out.println();
        System.out.println("=== sink write order (pairs where smaller seq was written later) ===");
        long totalInversions = 0;
        for (Map.Entry<String, List<SinkRow>> entry : sinkRows.entrySet()) {
            long inversions = countInversions(entry.getValue());
            totalInversions += inversions;
            if (inversions > 0) {
                System.out.printf("user=%-14s out_of_order_pairs=%d%n", entry.getKey(), inversions);
            }
        }
        System.out.printf("total_out_of_order_pairs=%d%n", totalInversions);
    }

    private static long countInversions(List<SinkRow> rows) {
        List<Long> distinctSeq = rows.stream().map(r -> r.seq).distinct().sorted().toList();
        int[] tree = new int[distinctSeq.size() + 1];
        long seen = 0;
        long inversions = 0;
        for (SinkRow row : rows) {
            int rank = Collections.binarySearch(distinctSeq, row.seq) + 1;
            long notGreater = prefixSum(tree, rank);
            inversions += seen - notGreater;
            add(tree, rank, 1);
            seen++;
        }
        return inversions;
    }

    private static long prefixSum(int[] tree, int index) {
        long sum = 0;
        for (int i = index; i > 0; i -= i & -i) sum += tree[i];
        return sum;
    }

    private static void add(int[] tree, int index, int delta) {
        for (int i = index; i < tree.length; i += i & -i) tree[i] += delta;
    }

    private static List<ConsumerRecord<String, String>> readTopic(String topic, String bootstrap) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "verify-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringDeserializer");
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringDeserializer");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 500);

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        List<TopicPartition> partitions = new ArrayList<>();
        for (var info : consumer.partitionsFor(topic)) {
            partitions.add(new TopicPartition(topic, info.partition()));
        }
        consumer.assign(partitions);
        consumer.seekToBeginning(partitions);
        Map<TopicPartition, Long> position = new HashMap<>();
        for (TopicPartition tp : partitions) position.put(tp, 0L);

        List<ConsumerRecord<String, String>> all = new ArrayList<>();
        long deadline = System.nanoTime() + 120_000_000_000L;
        while (System.nanoTime() < deadline) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
            for (ConsumerRecord<String, String> record : records) {
                all.add(record);
                TopicPartition tp = new TopicPartition(record.topic(), record.partition());
                position.put(tp, record.offset() + 1);
            }
            if (records.isEmpty()) {
                Map<TopicPartition, Long> ends = consumer.endOffsets(partitions);
                boolean complete = true;
                for (TopicPartition tp : partitions) {
                    if (position.get(tp) < ends.getOrDefault(tp, 0L)) complete = false;
                }
                if (complete) break;
            }
        }
        consumer.close(Duration.ofSeconds(10));
        return all;
    }

    private record SinkRow(String userId, long seq, String eventId, OffsetDateTime processedAt) {}

    private static String env(String name, String defaultValue) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? defaultValue : value;
    }
}
