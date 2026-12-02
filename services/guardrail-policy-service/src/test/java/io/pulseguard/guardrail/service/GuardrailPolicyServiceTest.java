package io.pulseguard.guardrail.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.when;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.pulseguard.guardrail.config.CircuitBreakerConfiguration;
import io.pulseguard.guardrail.config.GuardrailProperties;
import io.pulseguard.guardrail.model.EvaluateRequest;
import io.pulseguard.guardrail.model.EvaluateResponse;
import io.pulseguard.guardrail.model.EvaluateResponse.Decision;
import io.pulseguard.guardrail.model.TenantRiskState;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class GuardrailPolicyServiceTest {

    @Mock
    private RedisRiskReader riskReader;

    private SimpleMeterRegistry meterRegistry;
    private CircuitBreaker circuitBreaker;
    private GuardrailPolicyService service;

    @BeforeEach
    void setUp() {
        meterRegistry = new SimpleMeterRegistry();
        GuardrailProperties props = new GuardrailProperties(
                new GuardrailProperties.RedisConfig("pulseguard:risk:", "pulseguard:scorer:heartbeat", true, 15000),
                new GuardrailProperties.PolicyConfig(0.55, 0.80, 10, 30.0, 80.0, 0.45, 0.80),
                new GuardrailProperties.CircuitBreakerProps(50.0f, 6, 4, 5000, 2)
        );
        CircuitBreakerConfiguration cbConfig = new CircuitBreakerConfiguration();
        CircuitBreakerRegistry registry = cbConfig.circuitBreakerRegistry(props, meterRegistry);
        circuitBreaker = cbConfig.riskStoreCircuitBreaker(registry);

        LocalSlidingWindowGuard localGuard = new LocalSlidingWindowGuard(props);
        service = new GuardrailPolicyService(riskReader, localGuard, circuitBreaker, props, meterRegistry);
    }

    @Test
    void returnsBlockWhenMlRiskExceedsBlockThreshold() {
        TenantRiskState highRisk = new TenantRiskState(
                "tenant-attack", 0.91, 1.5, List.of("HIGH_401_403_BURST"),
                "pg-transformer-v1.0.0", System.currentTimeMillis(), 50, 0.8, 12.0
        );
        when(riskReader.readFreshRiskState("tenant-attack")).thenReturn(Optional.of(highRisk));

        EvaluateResponse resp = service.evaluate(
                new EvaluateRequest("tenant-attack", "auth", "POST", null, null, null, null)
        );

        assertThat(resp.decision()).isEqualTo(Decision.BLOCK);
        assertThat(resp.source()).isEqualTo("ML_AND_RULES");
        assertThat(resp.modelVersion()).isEqualTo("pg-transformer-v1.0.0");
        assertThat(resp.reason()).contains("HIGH_401_403_BURST");
    }

    @Test
    void returnsThrottleWhenMlRiskInThrottleBand() {
        TenantRiskState medRisk = new TenantRiskState(
                "tenant-warn", 0.65, 0.9, List.of("ENDPOINT_ENUMERATION"),
                "pg-transformer-v1.0.0", System.currentTimeMillis(), 35, 0.3, 4.0
        );
        when(riskReader.readFreshRiskState("tenant-warn")).thenReturn(Optional.of(medRisk));

        EvaluateResponse resp = service.evaluate(
                new EvaluateRequest("tenant-warn", "search", "GET", null, null, null, null)
        );

        assertThat(resp.decision()).isEqualTo(Decision.THROTTLE);
        assertThat(resp.source()).isEqualTo("ML_AND_RULES");
    }

    @Test
    void tripsCircuitBreakerAndFallsBackCleanlyWhenScorerUnavailable() {
        when(riskReader.readFreshRiskState("tenant-ok"))
                .thenThrow(new ScorerUnavailableException("Scorer heartbeat missing"));

        for (int i = 0; i < 6; i++) {
            EvaluateResponse resp = service.evaluate(
                    new EvaluateRequest("tenant-ok", "catalog", "GET", 200, 10.0, 0L, null)
            );
            assertThat(resp.decision()).isEqualTo(Decision.ALLOW);
            assertThat(resp.source()).isEqualTo("FALLBACK_LOCAL_RULES");
            assertThat(resp.modelVersion()).isEqualTo("deterministic-fallback-v1");
        }

        assertThat(circuitBreaker.getState()).isEqualTo(CircuitBreaker.State.OPEN);
        assertThat(meterRegistry.counter("guardrail.fallback.invocations").count()).isEqualTo(6.0);
    }
}
