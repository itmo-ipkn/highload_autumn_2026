package ru.itmo.highload.consumer;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collection;
import java.util.HashSet;
import java.util.Map;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ConsumerAwareRebalanceListener;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.RetryListener;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
@Profile("consumer")
public class ConsumerConfiguration {
    private static final Logger log = LoggerFactory.getLogger(ConsumerConfiguration.class);

    @Bean
    DefaultErrorHandler errorHandler(KafkaTemplate<String, String> template) {
        var recoverer = new DeadLetterPublishingRecoverer(template,
                (record, exception) -> new TopicPartition("events.dlt", record.partition()));
        recoverer.setFailIfSendResultIsError(true);
        recoverer.setWaitForSendResultTimeout(Duration.ofSeconds(40));
        recoverer.setHeadersFunction((record, exception) -> new RecordHeaders()
                .add("error-reason", rootCause(exception).toString().getBytes(StandardCharsets.UTF_8))
                .add("original-topic", record.topic().getBytes(StandardCharsets.UTF_8))
                .add("original-partition", Integer.toString(record.partition()).getBytes(StandardCharsets.UTF_8))
                .add("original-offset", Long.toString(record.offset()).getBytes(StandardCharsets.UTF_8)));
        var handler = new DefaultErrorHandler(recoverer, new FixedBackOff(100, 2));
        handler.setClassifications(Map.of(Exception.class, true), true);
        handler.setBackOffFunction((record, exception) -> rootCause(exception) instanceof PoisonEventException
                ? new FixedBackOff(100, 2) : new FixedBackOff(1000, FixedBackOff.UNLIMITED_ATTEMPTS));
        handler.setRetryListeners(new RetryListener() {
            @Override
            public void failedDelivery(ConsumerRecord<?, ?> record, Exception exception, int deliveryAttempt) {
                log.warn("consumer.retry partition={} offset={} attempt={} reason={}",
                        record.partition(), record.offset(), deliveryAttempt, rootCause(exception).toString());
            }

            @Override
            public void recovered(ConsumerRecord<?, ?> record, Exception exception) {
                log.info("consumer.dlt_confirmed partition={} offset={}", record.partition(), record.offset());
            }
        });
        return handler;
    }

    @Bean
    ConcurrentKafkaListenerContainerFactory<String, String> kafkaListenerContainerFactory(
            ConsumerFactory<String, String> consumers, DefaultErrorHandler errorHandler) {
        var factory = new ConcurrentKafkaListenerContainerFactory<String, String>();
        factory.setConsumerFactory(consumers);
        factory.setConcurrency(1);
        factory.setCommonErrorHandler(errorHandler);
        var container = factory.getContainerProperties();
        container.setAckMode(ContainerProperties.AckMode.RECORD);
        container.setSyncCommits(true);
        container.setShutdownTimeout(120_000);
        container.setConsumerRebalanceListener(new ConsumerAwareRebalanceListener() {
            @Override
            public void onPartitionsRevokedAfterCommit(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
                log.info("rebalance.revoked_after_commit partitions={}", partitions);
            }

            @Override
            public void onPartitionsAssigned(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
                if (!partitions.isEmpty()) {
                    log.info("rebalance.assigned partitions={} committed={}", partitions,
                            consumer.committed(new HashSet<>(partitions), Duration.ofSeconds(10)));
                }
            }

            @Override
            public void onPartitionsLost(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
                log.warn("rebalance.lost partitions={} no_commit=true", partitions);
            }
        });
        return factory;
    }

    private static Throwable rootCause(Throwable exception) {
        Throwable cause = exception;
        while (cause.getCause() != null && cause.getCause() != cause) {
            cause = cause.getCause();
        }
        return cause;
    }
}
