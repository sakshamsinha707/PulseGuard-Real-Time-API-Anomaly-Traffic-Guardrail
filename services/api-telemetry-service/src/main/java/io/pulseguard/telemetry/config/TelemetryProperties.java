package io.pulseguard.telemetry.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "pulseguard")
public record TelemetryProperties(
        KafkaConfig kafka,
        IdempotencyConfig idempotency
) {
    public record KafkaConfig(
            String topic,
            long sendTimeoutMs
    ) {
        public KafkaConfig {
            if (topic == null || topic.isBlank()) {
                topic = "api.telemetry.v1";
            }
            if (sendTimeoutMs <= 0) {
                sendTimeoutMs = 2000L;
            }
        }
    }

    public record IdempotencyConfig(
            String keyPrefix,
            long ttlSeconds
    ) {
        public IdempotencyConfig {
            if (keyPrefix == null || keyPrefix.isBlank()) {
                keyPrefix = "pulseguard:idemp:";
            }
            if (ttlSeconds <= 0) {
                ttlSeconds = 3600L;
            }
        }
    }
}
