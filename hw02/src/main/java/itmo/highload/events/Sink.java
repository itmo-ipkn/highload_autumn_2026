package itmo.highload.events;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;

final class Sink {
    static Connection open() throws Exception {
        var password = Files.readString(Path.of("/run/local/password")).strip();
        return DriverManager.getConnection(Config.value("JDBC_URL"), Config.value("DB_USER"), password);
    }

    // Acquire the per-user lock before allocating write_id. The lock lasts through commit.
    static boolean save(Connection db, Event event, ConsumerRecord<String, String> record, String pod)
            throws SQLException {
        db.setAutoCommit(false);
        try (var lock = db.prepareStatement("SELECT pg_advisory_xact_lock(?)");
             var insert = db.prepareStatement("""
                     INSERT INTO processed(user_id, seq, event_id, pod_id, topic, partition_id, kafka_offset)
                     VALUES (?,?,?,?,?,?,?) ON CONFLICT(event_id) DO NOTHING
                     """)) {
            lock.setLong(1, event.user_id());
            lock.execute();
            insert.setLong(1, event.user_id());
            insert.setLong(2, event.seq());
            insert.setObject(3, event.event_id());
            insert.setString(4, pod);
            insert.setString(5, record.topic());
            insert.setInt(6, record.partition());
            insert.setLong(7, record.offset());
            boolean fresh = insert.executeUpdate() == 1;
            if (!fresh) {
                try (var duplicate = db.prepareStatement("""
                        INSERT INTO duplicate_attempts(event_id, attempts) VALUES (?, 1)
                        ON CONFLICT(event_id) DO UPDATE SET attempts = duplicate_attempts.attempts + 1
                        """)) {
                    duplicate.setObject(1, event.event_id());
                    duplicate.executeUpdate();
                }
            }
            db.commit();
            return fresh;
        } catch (SQLException e) {
            db.rollback();
            throw e;
        }
    }
}
