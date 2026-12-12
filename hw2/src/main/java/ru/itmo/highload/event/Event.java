package ru.itmo.highload.event;

import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.annotation.JsonNaming;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;

@JsonNaming(PropertyNamingStrategies.SnakeCaseStrategy.class)
public record Event(UUID eventId, String userId, String type, long seq,
                    Instant producedAt, Map<String, Object> payload) {
    public Event {
        if (eventId == null || userId == null || userId.isBlank() || seq < 1
                || producedAt == null || payload == null
                || !("page_view".equals(type) || "add_to_cart".equals(type) || "purchase".equals(type))) {
            throw new IllegalArgumentException("Invalid event");
        }
        payload = Map.copyOf(payload);
    }

    public boolean poison() {
        return Boolean.TRUE.equals(payload.get("poison"));
    }
}
