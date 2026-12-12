package ru.itmo.highload.producer;

import java.util.List;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import ru.itmo.highload.LabProperties;
import ru.itmo.highload.event.Event;
import ru.itmo.highload.event.EventCodec;

@Repository
@Profile("producer")
public class ProducerStore {
    private final JdbcTemplate jdbc;
    private final EventCodec codec;
    private final LabProperties properties;

    public ProducerStore(JdbcTemplate jdbc, EventCodec codec, LabProperties properties) {
        this.jdbc = jdbc;
        this.codec = codec;
        this.properties = properties;
    }

    public void initialize() {
        jdbc.update("""
                INSERT INTO producer_runs (producer_id, users_count, target_events, key_mode)
                VALUES (?, ?, ?, ?) ON CONFLICT (producer_id) DO NOTHING
                """, properties.instanceId(), properties.usersPerProducer(), properties.eventsPerProducer(),
                properties.keyMode());
        Boolean compatible = jdbc.queryForObject("""
                SELECT users_count = ? AND target_events = ? AND key_mode = ?
                FROM producer_runs WHERE producer_id = ?
                """, Boolean.class, properties.usersPerProducer(), properties.eventsPerProducer(),
                properties.keyMode(), properties.instanceId());
        if (!Boolean.TRUE.equals(compatible)) {
            throw new IllegalStateException("Producer settings changed: use a fresh Compose project for a new experiment");
        }
        jdbc.update("UPDATE producer_runs SET finished = false WHERE producer_id = ?", properties.instanceId());
    }

    public List<Event> pending() {
        return jdbc.query("""
                SELECT event_json FROM produced_events
                WHERE producer_id = ? AND published_at IS NULL ORDER BY event_index
                """, (row, rowNumber) -> codec.decode(row.getString(1)), properties.instanceId());
    }

    public long generatedCount() {
        return jdbc.queryForObject("""
                SELECT COALESCE(MAX(event_index), 0) FROM produced_events WHERE producer_id = ?
                """, Long.class, properties.instanceId());
    }

    public void save(long index, Event event) {
        jdbc.update("""
                INSERT INTO produced_events (event_id, producer_id, event_index, user_id, seq, event_json)
                VALUES (?, ?, ?, ?, ?, ?)
                """, event.eventId(), properties.instanceId(), index, event.userId(), event.seq(), codec.encode(event));
    }

    public void published(Event event, int partition, long offset) {
        jdbc.update("""
                UPDATE produced_events SET published_at = clock_timestamp(), kafka_partition = ?, kafka_offset = ?
                WHERE event_id = ?
                """, partition, offset, event.eventId());
    }

    public void finish() {
        jdbc.update("UPDATE producer_runs SET finished = true WHERE producer_id = ?", properties.instanceId());
    }
}
