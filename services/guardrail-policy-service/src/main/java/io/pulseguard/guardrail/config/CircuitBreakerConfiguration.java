package io.pulseguard.guardrail.config;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.github.resilience4j.micrometer.tagged.TaggedCircuitBreakerMetrics;
import io.micrometer.core.instrument.MeterRegistry;
import io.pulseguard.guardrail.service.ScorerUnavailableException;
import java.time.Duration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class CircuitBreakerConfiguration {

    public static final String RISK_STORE_CB = "redisRiskStore";

    @Bean
    public CircuitBreakerRegistry circuitBreakerRegistry(
            GuardrailProperties props,
            MeterRegistry meterRegistry
    ) {
        GuardrailProperties.CircuitBreakerProps cbProps = props.circuitBreaker();
        CircuitBreakerConfig config = CircuitBreakerConfig.custom()
                .failureRateThreshold(cbProps.failureRateThreshold())
                .slidingWindowType(CircuitBreakerConfig.SlidingWindowType.COUNT_BASED)
                .slidingWindowSize(cbProps.slidingWindowSize())
                .minimumNumberOfCalls(cbProps.minimumNumberOfCalls())
                .waitDurationInOpenState(Duration.ofMillis(cbProps.waitDurationInOpenStateMs()))
                .permittedNumberOfCallsInHalfOpenState(cbProps.permittedCallsInHalfOpenState())
                .automaticTransitionFromOpenToHalfOpenEnabled(true)
                .recordExceptions(ScorerUnavailableException.class, RuntimeException.class)
                .build();

        CircuitBreakerRegistry registry = CircuitBreakerRegistry.of(config);
        TaggedCircuitBreakerMetrics.ofCircuitBreakerRegistry(registry).bindTo(meterRegistry);

        CircuitBreaker cb = registry.circuitBreaker(RISK_STORE_CB);
        cb.getEventPublisher().onStateTransition(event ->
                meterRegistry.counter(
                        "guardrail.circuitbreaker.transitions",
                        "name", RISK_STORE_CB,
                        "from", event.getStateTransition().getFromState().name(),
                        "to", event.getStateTransition().getToState().name()
                ).increment()
        );
        return registry;
    }

    @Bean
    public CircuitBreaker riskStoreCircuitBreaker(CircuitBreakerRegistry registry) {
        return registry.circuitBreaker(RISK_STORE_CB);
    }
}
