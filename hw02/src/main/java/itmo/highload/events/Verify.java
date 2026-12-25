package itmo.highload.events;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;

public final class Verify {
    private static String header(ConsumerRecord<String,String> record, String name) {
        var h = record.headers().lastHeader(name);
        if (h == null || h.value() == null) throw new IllegalStateException("DLT: missing " + name);
        return new String(h.value(), StandardCharsets.UTF_8);
    }

    private static void readDeadLetters(Connection db) throws Exception {
        var props = Config.kafka("verify");
        props.setProperty("enable.auto.commit","false");
        props.setProperty("auto.offset.reset","earliest");
        props.setProperty("default.api.timeout.ms","15000");
        try (var kafka = new KafkaConsumer<>(props,new StringDeserializer(),new StringDeserializer());
             var add = db.prepareStatement("INSERT INTO dead VALUES (?,?,?) ON CONFLICT(event_id) DO NOTHING")) {
            var partitions = kafka.partitionsFor("events.dlt").stream()
                    .map(p -> new TopicPartition(p.topic(), p.partition())).toList();
            kafka.assign(partitions);
            var ends = kafka.endOffsets(partitions);
            kafka.seekToBeginning(partitions);
            long deadline = System.nanoTime() + Duration.ofSeconds(45).toNanos();
            int records = 0;
            while (partitions.stream().anyMatch(tp -> kafka.position(tp) < ends.get(tp))) {
                if (System.nanoTime() > deadline) throw new IllegalStateException("DLT snapshot timed out");
                for (var r : kafka.poll(Duration.ofMillis(400))) {
                    if (r.offset() >= ends.get(new TopicPartition(r.topic(),r.partition()))) continue;
                    Event e = Event.decode(r.value());
                    if (!e.payload().path("poison").asBoolean() || !header(r,"attempts").equals("3")
                            || !header(r,"original-topic").equals("events")
                            || Integer.parseInt(header(r,"original-partition")) != r.partition()
                            || Long.parseLong(header(r,"original-offset")) < 0 || header(r,"reason").isBlank()) {
                        throw new IllegalStateException("Invalid DLT event " + e.event_id());
                    }
                    add.setObject(1, e.event_id());
                    add.setLong(2, e.user_id());
                    add.setLong(3, e.seq());
                    add.addBatch();
                    if (++records % 500 == 0) add.executeBatch();
                    if (records == 1) {
                        System.out.printf("DLT sample: events-%s offset=%s attempts=3 reason=%s%n",
                                header(r,"original-partition"),header(r,"original-offset"),header(r,"reason"));
                    }
                }
            }
            add.executeBatch();
            System.out.println("DLT records=" + records + " | offsets of events-processor unchanged by verify");
        }
    }

    private static void report(Connection db) throws SQLException {
        String sql = """
                WITH ordered AS (
                   SELECT user_id, seq, max(seq) OVER (PARTITION BY user_id ORDER BY write_id
                      ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS prior_max
                   FROM processed
                ), saved AS (
                   SELECT user_id, count(*) AS ok, count(*) FILTER (WHERE seq < prior_max) AS late
                   FROM ordered GROUP BY user_id
                ), seen AS (
                   SELECT user_id, seq FROM processed UNION SELECT user_id, seq FROM dead
                ), observed AS (
                   SELECT user_id, count(*) AS distinct_seq, max(seq) AS last_seen FROM seen GROUP BY user_id
                ), bad AS (
                   SELECT user_id, count(*) AS dlt FROM dead GROUP BY user_id
                ), expected AS (
                   SELECT user_id, max(seq) AS last_ack FROM produced WHERE pending IS NULL GROUP BY user_id
                )
                SELECT user_id, coalesce(ok,0), coalesce(dlt,0), greatest(last_seen,last_ack),
                       greatest(last_seen,last_ack)-coalesce(distinct_seq,0), coalesce(late,0)
                FROM observed FULL JOIN expected USING(user_id)
                LEFT JOIN saved USING(user_id) LEFT JOIN bad USING(user_id)
                ORDER BY user_id
                """;
        try (var st = db.createStatement()) {
            long rows=0, dead=0, missing=0, late=0;
            int users=0;
            System.out.println(" user    sink     DLT  max_seq   missing   late");
            try (var rs = st.executeQuery(sql)) {
                while (rs.next()) {
                    System.out.printf("%5d %7d %7d %8d %9d %6d%n",rs.getLong(1),rs.getLong(2),
                            rs.getLong(3),rs.getLong(4),rs.getLong(5),rs.getLong(6));
                    users++;
                    rows+=rs.getLong(2);
                    dead+=rs.getLong(3);
                    missing+=rs.getLong(5);
                    late+=rs.getLong(6);
                }
            }
            try (var rs = st.executeQuery("""
                    SELECT (SELECT coalesce(sum(attempts),0) FROM duplicate_attempts),
                           (SELECT count(*) FROM produced WHERE pending IS NOT NULL),
                           (SELECT count(*) FROM processed JOIN dead USING(event_id)),
                           (SELECT count(*) FROM produced WHERE pending IS NULL)
                    """)) {
                rs.next();
                System.out.printf("users=%d acked=%d sink=%d dlt_unique=%d pending=%d overlap=%d%n",
                        users,rs.getLong(4),rows,dead,rs.getLong(2),rs.getLong(3));
                System.out.printf("missing=%d duplicates=%d out_of_order=%d%n",missing,rs.getLong(1),late);
            }
        }
    }

    public static void main(String[] args) throws Exception {
        System.out.println(Config.value("GITHUB_LOGIN") + " " + Instant.now());
        try (var db=Sink.open(); var st=db.createStatement()) {
            st.execute("CREATE TEMP TABLE dead(event_id uuid PRIMARY KEY,user_id bigint,seq bigint)");
            db.setAutoCommit(false);
            db.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
            readDeadLetters(db);
            report(db);
            db.rollback();
        }
    }
}
