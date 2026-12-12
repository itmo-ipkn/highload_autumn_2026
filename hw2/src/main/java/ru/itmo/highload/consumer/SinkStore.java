package ru.itmo.highload.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.support.TransactionTemplate;
import ru.itmo.highload.event.Event;

@Repository
@Profile("consumer")
public class SinkStore {
    private final JdbcTemplate jdbc;
    private final TransactionTemplate transactions;

    public SinkStore(JdbcTemplate jdbc, TransactionTemplate transactions) {
        this.jdbc = jdbc;
        this.transactions = transactions;
    }

    public boolean save(Event event, int consumerId, ConsumerRecord<String, String> record) {
        return Boolean.TRUE.equals(transactions.execute(status -> {
            jdbc.query("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))",
                    row -> { }, event.userId());
            int inserted = jdbc.update("""
                    INSERT INTO processed_events
                        (event_id, user_id, seq, consumer_id, topic, kafka_partition, kafka_offset, event_json)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT (event_id) DO NOTHING
                    """, event.eventId(), event.userId(), event.seq(), consumerId,
                    record.topic(), record.partition(), record.offset(), record.value());
            if (inserted == 0) {
                jdbc.update("""
                        INSERT INTO consumer_metrics (consumer_id, duplicates) VALUES (?, 1)
                        ON CONFLICT (consumer_id) DO UPDATE SET duplicates = consumer_metrics.duplicates + 1
                        """, consumerId);
            }
            return inserted == 1;
        }));
    }
}
