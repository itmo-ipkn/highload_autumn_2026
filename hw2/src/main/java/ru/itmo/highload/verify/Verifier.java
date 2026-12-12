package ru.itmo.highload.verify;

import java.time.Duration;
import java.util.List;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;
import ru.itmo.highload.LabProperties;
import ru.itmo.highload.event.Event;
import ru.itmo.highload.event.EventCodec;

@Component
@Profile("verify")
public class Verifier {
    private final JdbcTemplate jdbc;
    private final TransactionTemplate transactions;
    private final EventCodec codec;
    private final LabProperties properties;
    private final KafkaProperties kafkaProperties;

    public Verifier(JdbcTemplate jdbc, TransactionTemplate transactions, EventCodec codec,
                    LabProperties properties, KafkaProperties kafkaProperties) {
        this.jdbc = jdbc;
        this.transactions = transactions;
        this.codec = codec;
        this.properties = properties;
        this.kafkaProperties = kafkaProperties;
    }

    public int verify() throws Exception {
        transactions.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
        transactions.setReadOnly(true);
        long deadline = System.nanoTime() + Duration.ofSeconds(properties.verifyTimeoutSeconds()).toNanos();
        try (var deadLetters = new DeadLetterReader(kafkaProperties.getBootstrapServers(), codec)) {
            while (true) {
                Snapshot snapshot = snapshot();
                List<Event> dlt = deadLetters.read();
                VerificationReport report = VerificationAnalyzer.analyze(snapshot.generated(), snapshot.processed(),
                        dlt, snapshot.duplicates());
                long lag = deadLetters.lag();
                boolean drained = snapshot.finishedProducers() == 3 && snapshot.pendingPublications() == 0 && lag == 0;
                if ((drained && report.missingEvents() == 0) || System.nanoTime() >= deadline) {
                    print(report, snapshot, lag);
                    boolean passed = drained && report.passed(properties.expectOrder());
                    System.out.println("RESULT=" + (passed ? "PASS" : "FAIL")
                            + " expect_order=" + properties.expectOrder());
                    return passed ? 0 : 1;
                }
                System.out.printf("waiting finished_producers=%d/3 generated=%d missing=%d pending=%d lag=%d%n",
                        snapshot.finishedProducers(), report.generated(), report.missingEvents(),
                        snapshot.pendingPublications(), lag);
                Thread.sleep(1000);
            }
        }
    }

    private Snapshot snapshot() {
        return transactions.execute(status -> new Snapshot(
                jdbc.query("SELECT event_json FROM produced_events ORDER BY producer_id, event_index",
                        (row, rowNumber) -> codec.decode(row.getString(1))),
                jdbc.query("SELECT event_json FROM processed_events ORDER BY processing_order",
                        (row, rowNumber) -> codec.decode(row.getString(1))),
                jdbc.queryForObject("SELECT COALESCE(SUM(duplicates), 0) FROM consumer_metrics", Long.class),
                jdbc.queryForObject("SELECT COUNT(*) FROM producer_runs WHERE finished", Integer.class),
                jdbc.queryForObject("SELECT COUNT(*) FROM produced_events WHERE published_at IS NULL", Long.class)));
    }

    private void print(VerificationReport report, Snapshot snapshot, long lag) {
        System.out.printf("generated=%d sink=%d dlt_unique=%d dlt_duplicates=%d%n",
                report.generated(), report.processed(), report.deadLetters(), report.deadLetterDuplicates());
        System.out.printf("dedup_discarded=%d missing_events=%d unexpected_events=%d invalid_events=%d%n",
                report.discardedDuplicates(), report.missingEvents(), report.unexpectedEvents(), report.invalidEvents());
        System.out.printf("order_violations=%d finished_producers=%d/3 pending_publications=%d group_lag=%d%n",
                report.orderViolations(), snapshot.finishedProducers(), snapshot.pendingPublications(), lag);
        for (var user : report.users()) {
            System.out.printf("user=%s expected=%d accounted=%d missing_seq=%d order_violations=%d%n",
                    user.userId(), user.expected(), user.accounted(), user.missingSequences(), user.orderViolations());
        }
    }

    private record Snapshot(List<Event> generated, List<Event> processed, long duplicates,
                            int finishedProducers, long pendingPublications) {
    }
}
