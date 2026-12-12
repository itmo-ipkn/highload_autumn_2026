package ru.itmo.highload.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import ru.itmo.highload.LabProperties;
import ru.itmo.highload.event.Event;
import ru.itmo.highload.event.EventCodec;

@Component
@Profile("consumer")
public class EventListener {
    private static final Logger log = LoggerFactory.getLogger(EventListener.class);
    private final SinkStore sink;
    private final EventCodec codec;
    private final LabProperties properties;

    public EventListener(SinkStore sink, EventCodec codec, LabProperties properties) {
        this.sink = sink;
        this.codec = codec;
        this.properties = properties;
    }

    @KafkaListener(topics = "events", groupId = "events-processor", clientIdPrefix = "consumer-${app.instance-id}")
    public void process(ConsumerRecord<String, String> record) throws InterruptedException {
        Event event = codec.decode(record.value());
        Thread.sleep(properties.processingDelayMs());
        if (event.poison()) {
            throw new PoisonEventException("payload.poison=true event_id=" + event.eventId());
        }
        boolean inserted = sink.save(event, properties.instanceId(), record);
        log.info("sink.{} consumer={} user={} seq={} event_id={} partition={} offset={}",
                inserted ? "inserted" : "duplicate", properties.instanceId(), event.userId(), event.seq(),
                event.eventId(), record.partition(), record.offset());
        if (properties.afterWriteDelayMs() > 0) {
            log.info("consumer.before_ack consumer={} partition={} offset={} delay_ms={}",
                    properties.instanceId(), record.partition(), record.offset(), properties.afterWriteDelayMs());
            Thread.sleep(properties.afterWriteDelayMs());
        }
    }
}
