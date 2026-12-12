package ru.itmo.highload.producer;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.RoundRobinPartitioner;
import org.apache.kafka.common.KafkaException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.kafka.DefaultKafkaProducerFactoryCustomizer;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import ru.itmo.highload.LabProperties;
import ru.itmo.highload.event.Event;
import ru.itmo.highload.event.EventCodec;

@Component
@Profile("producer")
public class EventProducer implements SmartLifecycle {
    private static final Logger log = LoggerFactory.getLogger(EventProducer.class);
    private final KafkaTemplate<String, String> kafka;
    private final ProducerStore store;
    private final EventCodec codec;
    private final LabProperties properties;
    private volatile boolean running;
    private volatile boolean stopping;
    private Thread worker;

    public EventProducer(KafkaTemplate<String, String> kafka, ProducerStore store,
                         EventCodec codec, LabProperties properties) {
        this.kafka = kafka;
        this.store = store;
        this.codec = codec;
        this.properties = properties;
    }

    @Bean
    static DefaultKafkaProducerFactoryCustomizer partitioner(LabProperties properties) {
        return factory -> {
            if (properties.keyMode().equals("none")) {
                factory.updateConfigs(Map.of(ProducerConfig.PARTITIONER_CLASS_CONFIG, RoundRobinPartitioner.class));
            }
        };
    }

    @Override
    public void start() {
        store.initialize();
        stopping = false;
        running = true;
        worker = Thread.ofPlatform().name("event-generator").start(this::generate);
    }

    private void generate() {
        boolean failed = false;
        try {
            long index = store.generatedCount();
            while (!stopping) {
                long startedAt = System.nanoTime();
                List<Event> pending = store.pending();
                Event event;
                if (!pending.isEmpty()) {
                    event = pending.getFirst();
                } else {
                    if (properties.eventsPerProducer() > 0 && index >= properties.eventsPerProducer()) {
                        break;
                    }
                    event = EventFactory.create(properties.instanceId(), ++index, properties.usersPerProducer());
                    store.save(index, event);
                }
                if (!publish(event)) {
                    break;
                }
                long remaining = 1_000_000_000L / properties.ratePerSecond() - (System.nanoTime() - startedAt);
                if (remaining > 0 && !stopping) {
                    Thread.sleep(java.time.Duration.ofNanos(remaining));
                }
            }
            kafka.flush();
            if (store.pending().isEmpty()) {
                store.finish();
                log.info("producer.finished producer={} generated={}", properties.instanceId(), index);
            } else {
                log.warn("producer.pending producer={} durable event will be retried on restart", properties.instanceId());
            }
        } catch (Exception exception) {
            failed = true;
            log.error("producer.failed producer={}", properties.instanceId(), exception);
        } finally {
            running = false;
        }
        if (failed) {
            System.exit(1);
        }
    }

    private boolean publish(Event event) throws InterruptedException {
        while (true) {
            try {
                String key = properties.keyMode().equals("user_id") ? event.userId() : null;
                var result = kafka.send("events", key, codec.encode(event)).get();
                var metadata = result.getRecordMetadata();
                store.published(event, metadata.partition(), metadata.offset());
                log.info("producer.sent producer={} user={} seq={} partition={} offset={}",
                        properties.instanceId(), event.userId(), event.seq(), metadata.partition(), metadata.offset());
                return true;
            } catch (ExecutionException | KafkaException exception) {
                log.error("producer.send_failed event_id={} retry_same_event=true reason={}",
                        event.eventId(), exception.toString());
                if (stopping) {
                    return false;
                }
                Thread.sleep(500);
            }
        }
    }

    @Override
    public void stop() {
        stopping = true;
        if (worker != null && worker != Thread.currentThread()) {
            try {
                worker.join(120_000);
                if (worker.isAlive()) {
                    log.error("producer.shutdown_timeout pending events remain in PostgreSQL");
                    worker.interrupt();
                }
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
            }
        }
        running = false;
    }

    @Override
    public boolean isRunning() {
        return running;
    }
}
