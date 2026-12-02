package io.pulseguard.telemetry.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.pulseguard.telemetry.config.TelemetryProperties;
import java.time.Duration;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

@ExtendWith(MockitoExtension.class)
class IdempotencyStoreTest {

    @Mock
    private StringRedisTemplate redisTemplate;

    @Mock
    private ValueOperations<String, String> valueOps;

    private IdempotencyStore store;

    @BeforeEach
    void setUp() {
        TelemetryProperties props = new TelemetryProperties(
                new TelemetryProperties.KafkaConfig("api.telemetry.v1", 2000),
                new TelemetryProperties.IdempotencyConfig("pulseguard:idemp:", 3600)
        );
        store = new IdempotencyStore(redisTemplate, props);
    }

    @Test
    void tryAcquireReturnsTrueWhenSetIfAbsentSucceeds() {
        when(redisTemplate.opsForValue()).thenReturn(valueOps);
        when(valueOps.setIfAbsent("pulseguard:idemp:evt-1", "1", Duration.ofSeconds(3600)))
                .thenReturn(Boolean.TRUE);

        assertThat(store.tryAcquire("evt-1")).isTrue();
    }

    @Test
    void tryAcquireReturnsFalseOnDuplicate() {
        when(redisTemplate.opsForValue()).thenReturn(valueOps);
        when(valueOps.setIfAbsent("pulseguard:idemp:evt-1", "1", Duration.ofSeconds(3600)))
                .thenReturn(Boolean.FALSE);

        assertThat(store.tryAcquire("evt-1")).isFalse();
    }

    @Test
    void tryAcquireThrowsBackendUnavailableOnRedisFailure() {
        when(redisTemplate.opsForValue()).thenReturn(valueOps);
        when(valueOps.setIfAbsent("pulseguard:idemp:evt-1", "1", Duration.ofSeconds(3600)))
                .thenThrow(new RedisConnectionFailureException("Connection refused"));

        assertThatThrownBy(() -> store.tryAcquire("evt-1"))
                .isInstanceOf(TelemetryBackendUnavailableException.class);
    }

    @Test
    void releaseQuietlyDeletesKey() {
        store.releaseQuietly("evt-1");
        verify(redisTemplate).delete("pulseguard:idemp:evt-1");
    }
}
