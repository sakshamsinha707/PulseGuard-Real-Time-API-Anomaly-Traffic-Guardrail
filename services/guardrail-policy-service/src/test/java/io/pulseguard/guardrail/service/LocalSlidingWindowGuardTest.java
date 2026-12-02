package io.pulseguard.guardrail.service;

import static org.assertj.core.api.Assertions.assertThat;

import io.pulseguard.guardrail.config.GuardrailProperties;
import io.pulseguard.guardrail.model.EvaluateRequest;
import io.pulseguard.guardrail.service.LocalSlidingWindowGuard.LocalSnapshot;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class LocalSlidingWindowGuardTest {

    private LocalSlidingWindowGuard guard;
    private long baseMs;

    @BeforeEach
    void setUp() {
        baseMs = 1_700_000_000_000L;
        GuardrailProperties props = new GuardrailProperties(
                new GuardrailProperties.RedisConfig("pulseguard:risk:", "pulseguard:scorer:heartbeat", true, 15000),
                new GuardrailProperties.PolicyConfig(0.55, 0.80, 10, 5.0, 10.0, 0.45, 0.80),
                new GuardrailProperties.CircuitBreakerProps(50, 10, 5, 5000, 3)
        );
        guard = new LocalSlidingWindowGuard(props, Clock.fixed(Instant.ofEpochMilli(baseMs), ZoneOffset.UTC));
    }

    @Test
    void allowsNormalLowRateTraffic() {
        EvaluateRequest req = new EvaluateRequest("tenant-ok", "orders", "GET", 200, 10.0, 0L, baseMs);
        LocalSnapshot snap = guard.recordAndEvaluate(req);
        assertThat(snap.riskScore()).isLessThan(0.55);
        assertThat(snap.reason()).isEqualTo("NORMAL");
    }

    @Test
    void detectsVelocitySpikeInLocalSlidingWindow() {
        LocalSnapshot last = null;
        for (int i = 0; i < 105; i++) {
            last = guard.recordAndEvaluate(
                    new EvaluateRequest("tenant-fast", "search", "GET", 200, 5.0, 0L, baseMs + i * 10L)
            );
        }
        assertThat(last).isNotNull();
        assertThat(last.rps()).isGreaterThanOrEqualTo(10.0);
        assertThat(last.riskScore()).isGreaterThanOrEqualTo(0.80);
        assertThat(last.reason()).isEqualTo("LOCAL_VELOCITY_RULE");
    }

    @Test
    void detectsErrorFloodWhenMinimumSamplesMet() {
        LocalSnapshot last = null;
        for (int i = 0; i < 6; i++) {
            last = guard.recordAndEvaluate(
                    new EvaluateRequest("tenant-err", "auth", "POST", 401, 15.0, 100L, baseMs + i * 50L)
            );
        }
        assertThat(last).isNotNull();
        assertThat(last.errorRate()).isEqualTo(1.0);
        assertThat(last.riskScore()).isGreaterThanOrEqualTo(0.80);
        assertThat(last.reason()).isEqualTo("LOCAL_ERROR_RATE_RULE");
    }
}
