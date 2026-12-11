package ru.itmo.highload;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("app")
public record LabProperties(int instanceId, int usersPerProducer, long eventsPerProducer,
                            int ratePerSecond, String keyMode, long processingDelayMs,
                            long afterWriteDelayMs, int verifyTimeoutSeconds, boolean expectOrder) {
    public LabProperties {
        if (instanceId < 1 || usersPerProducer < 1 || eventsPerProducer < 0 || ratePerSecond < 1
                || processingDelayMs < 0 || afterWriteDelayMs < 0 || verifyTimeoutSeconds < 1) {
            throw new IllegalArgumentException("Invalid application limits or instance ID");
        }
        if (!"user_id".equals(keyMode) && !"none".equals(keyMode)) {
            throw new IllegalArgumentException("KEY_MODE must be user_id or none");
        }
    }
}
