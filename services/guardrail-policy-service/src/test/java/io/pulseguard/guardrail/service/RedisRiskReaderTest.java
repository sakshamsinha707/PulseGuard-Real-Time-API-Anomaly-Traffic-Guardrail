package io.pulseguard.guardrail.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.pulseguard.guardrail.config.GuardrailProperties;
import io.pulseguard.guardrail.model.TenantRiskState;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

@ExtendWith(MockitoExtension.class)
class RedisRiskReaderTest {

    @Mock
    private StringRedisTemplate redisTemplate;

    @Mock
    private ValueOperations<String, String> valueOps;

    private RedisRiskReader reader;
    private long nowMs;

    @BeforeEach
    void setUp() {
        nowMs = 1_700_000_000_000L;
        GuardrailProperties props = new GuardrailProperties(
                new GuardrailProperties.RedisConfig("pulseguard:risk:", "pulseguard:scorer:heartbeat", true, 15000),
                new GuardrailProperties.PolicyConfig(0.55, 0.80, 10, 30.0, 80.0, 0.45, 0.80),
                new GuardrailProperties.CircuitBreakerProps(50, 10, 5, 5000, 3)
        );
        reader = new RedisRiskReader(
                redisTemplate,
                new ObjectMapper(),
                props,
                Clock.fixed(Instant.ofEpochMilli(nowMs), ZoneOffset.UTC)
        );
    }

    @Test
    void returnsFreshRiskStateWhenHeartbeatAndRiskAreCurrent() {
        when(redisTemplate.opsForValue()).thenReturn(valueOps);
        String riskJson = """
                {
                  "tenant_id":"tenant-1",
                  "risk_score":0.87,
                  "recon_error":1.2,
                  "reason_tags":["HIGH_401_403_BURST"],
                  "model_version":"pg-transformer-v1.0.0",
                  "updated_at_ms":1699999998000,
                  "window_event_count":30,
                  "error_rate":0.75,
                  "rps":5.0
                }
                """;
        when(valueOps.multiGet(List.of("pulseguard:risk:tenant-1", "pulseguard:scorer:heartbeat")))
                .thenReturn(List.of(riskJson, String.valueOf(nowMs - 1000)));

        Optional<TenantRiskState> state = reader.readFreshRiskState("tenant-1");
        assertThat(state).isPresent();
        assertThat(state.get().riskScore()).isEqualTo(0.87);
        assertThat(state.get().modelVersion()).isEqualTo("pg-transformer-v1.0.0");
    }

    @Test
    void returnsEmptyWhenHeartbeatFreshAndNoTenantHistoryYet() {
        when(redisTemplate.opsForValue()).thenReturn(valueOps);
        when(valueOps.multiGet(List.of("pulseguard:risk:new-tenant", "pulseguard:scorer:heartbeat")))
                .thenReturn(Arrays.asList(null, String.valueOf(nowMs - 500)));

        assertThat(reader.readFreshRiskState("new-tenant")).isEmpty();
    }

    @Test
    void throwsWhenScorerHeartbeatMissing() {
        when(redisTemplate.opsForValue()).thenReturn(valueOps);
        when(valueOps.multiGet(List.of("pulseguard:risk:t1", "pulseguard:scorer:heartbeat")))
                .thenReturn(Arrays.asList(null, null));

        assertThatThrownBy(() -> reader.readFreshRiskState("t1"))
                .isInstanceOf(ScorerUnavailableException.class)
                .hasMessageContaining("heartbeat");
    }

    @Test
    void throwsWhenRedisFails() {
        when(redisTemplate.opsForValue()).thenReturn(valueOps);
        when(valueOps.multiGet(List.of("pulseguard:risk:t1", "pulseguard:scorer:heartbeat")))
                .thenThrow(new RedisConnectionFailureException("Connection refused"));

        assertThatThrownBy(() -> reader.readFreshRiskState("t1"))
                .isInstanceOf(ScorerUnavailableException.class);
    }
}
