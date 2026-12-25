import org.apache.kafka.clients.admin.Admin;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/** Sanity check for the host listener. Does not publish or consume records. */
class Brokers {
    public static void main(String[] args) throws Exception {
        var servers = "127.0.0.1:19092,127.0.0.1:29092,127.0.0.1:39092";
        try (var admin = Admin.create(Map.of("bootstrap.servers", servers, "default.api.timeout.ms", "10000",
                                             "request.timeout.ms", "5000"))) {
            var nodes = admin.describeCluster().nodes().get();
            var addresses = nodes.stream().map(n -> n.host() + ":" + n.port()).collect(Collectors.toSet());
            if (!addresses.equals(Set.of(servers.split(",")))) throw new IllegalStateException(addresses.toString());
            System.out.println("Host listeners: " + addresses);
            var topics = admin.describeTopics(Set.of("events", "events.dlt")).allTopicNames().get();
            for (var topic : topics.values()) {
                var partitions = topic.partitions();
                if (partitions.size() != 3 || partitions.stream().anyMatch(p ->
                        p.leader() == null || p.replicas().size() != 3 || p.isr().size() != 3))
                    throw new IllegalStateException(topic.toString());
                System.out.println(topic.name() + "  3 partitions, RF 3, ISR 3");
            }
        }
    }
}
