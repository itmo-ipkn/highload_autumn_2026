package ru.itmo.highload.producer;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import ru.itmo.highload.event.EventCodec;

class EventFactoryTest {
    @Test
    void producersOwnDisjointUsersAndGenerateContiguousSequencesWithTwoPercentPoison() {
        Set<String> owners = new HashSet<>();
        for (int producer = 1; producer <= 3; producer++) {
            Map<String, Long> sequences = new HashMap<>();
            int poison = 0;
            for (int index = 1; index <= 1000; index++) {
                var event = EventFactory.create(producer, index, 10);
                long previous = sequences.getOrDefault(event.userId(), 0L);
                assertThat(event.seq()).isEqualTo(previous + 1);
                sequences.put(event.userId(), event.seq());
                if (event.poison()) {
                    poison++;
                }
            }
            assertThat(poison).isEqualTo(20);
            for (String user : sequences.keySet()) {
                assertThat(owners.add(user)).isTrue();
            }
        }
        assertThat(owners).hasSize(30);
    }

    @Test
    void eventJsonUsesRequiredFieldNamesAndRoundTrips() {
        var event = EventFactory.create(1, 33, 10);
        var codec = new EventCodec();
        String json = codec.encode(event);
        assertThat(json).contains("\"event_id\"", "\"user_id\"", "\"produced_at\"", "\"payload\"");
        assertThat(codec.decode(json)).isEqualTo(event);
    }
}
