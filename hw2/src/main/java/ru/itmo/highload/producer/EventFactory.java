package ru.itmo.highload.producer;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import ru.itmo.highload.event.Event;

public final class EventFactory {
    private static final List<String> TYPES = List.of("page_view", "add_to_cart", "purchase");

    private EventFactory() {
    }

    public static Event create(int producerId, long index, int usersCount) {
        long userNumber = (index - 1) % usersCount + 1;
        long sequence = (index - 1) / usersCount + 1;
        return new Event(UUID.randomUUID(), "producer-" + producerId + "-user-" + userNumber,
                TYPES.get((int) ((index - 1) % TYPES.size())), sequence, Instant.now(),
                Map.of("producer_id", producerId, "poison", (index + producerId * 17L) % 50 == 0));
    }
}
