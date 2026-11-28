package ru.itmo.highload.event;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.springframework.stereotype.Component;

@Component
public class EventCodec {
    private final ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    public String encode(Event event) {
        try {
            return mapper.writeValueAsString(event);
        } catch (JsonProcessingException exception) {
            throw new IllegalArgumentException("Cannot serialize event", exception);
        }
    }

    public Event decode(String value) {
        try {
            return mapper.readValue(value, Event.class);
        } catch (JsonProcessingException exception) {
            throw new IllegalArgumentException("Cannot deserialize event", exception);
        }
    }
}
