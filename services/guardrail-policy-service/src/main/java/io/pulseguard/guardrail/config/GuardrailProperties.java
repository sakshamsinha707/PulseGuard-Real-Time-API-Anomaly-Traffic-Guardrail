package io.pulseguard.guardrail.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "pulseguard")
public record GuardrailProperties(
        RedisConfig redis,
        PolicyConfig policy,
        CircuitBreakerProps circuitBreaker
) {
    public record RedisConfig(
            String riskKeyPrefix,
            String heartbeatKey,
            boolean requireScorerHeartbeat,
            long riskStalenessMs
    ) {
        public RedisConfig {
            if (riskKeyPrefix == null || riskKeyPrefix.isBlank()) {
                riskKeyPrefix = "pulseguard:risk:";
            }
            if (heartbeatKey == null || heartbeatKey.isBlank()) {
                heartbeatKey = "pulseguard:scorer:heartbeat";
            }
            if (riskStalenessMs <= 0) {
                riskStalenessMs = 15000L;
            }
        }
    }

    public record PolicyConfig(
            double throttleThreshold,
            double blockThreshold,
            int localWindowSeconds,
            double localThrottleRps,
            double localBlockRps,
            double localThrottleErrorRate,
            double localBlockErrorRate
    ) {
        public PolicyConfig {
            if (throttleThreshold <= 0) {
                throttleThreshold = 0.55;
            }
            if (blockThreshold <= 0) {
                blockThreshold = 0.80;
            }
            if (localWindowSeconds <= 0) {
                localWindowSeconds = 10;
            }
            if (localThrottleRps <= 0) {
                localThrottleRps = 30.0;
            }
            if (localBlockRps <= 0) {
                localBlockRps = 80.0;
            }
            if (localThrottleErrorRate <= 0) {
                localThrottleErrorRate = 0.45;
            }
            if (localBlockErrorRate <= 0) {
                localBlockErrorRate = 0.80;
            }
        }
    }

    public record CircuitBreakerProps(
            float failureRateThreshold,
            int slidingWindowSize,
            int minimumNumberOfCalls,
            long waitDurationInOpenStateMs,
            int permittedCallsInHalfOpenState
    ) {
        public CircuitBreakerProps {
            if (failureRateThreshold <= 0) {
                failureRateThreshold = 50.0f;
            }
            if (slidingWindowSize <= 0) {
                slidingWindowSize = 10;
            }
            if (minimumNumberOfCalls <= 0) {
                minimumNumberOfCalls = 5;
            }
            if (waitDurationInOpenStateMs <= 0) {
                waitDurationInOpenStateMs = 5000L;
            }
            if (permittedCallsInHalfOpenState <= 0) {
                permittedCallsInHalfOpenState = 3;
            }
        }
    }
}
