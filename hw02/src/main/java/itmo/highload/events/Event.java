package itmo.highload.events;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.util.UUID;

/** produced_at is an ISO 8601 UTC timestamp. */
public record Event(UUID event_id, long user_id, String type, long seq, String produced_at, JsonNode payload) {
    public static final ObjectMapper JSON = new ObjectMapper();

    public String encode() throws IOException {
        return JSON.writeValueAsString(this);
    }

    public static Event decode(String json) throws IOException {
        return JSON.readValue(json, Event.class);
    }
}
