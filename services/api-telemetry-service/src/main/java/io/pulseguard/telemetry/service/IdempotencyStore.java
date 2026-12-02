package io.pulseguard.telemetry.service;

import io.pulseguard.telemetry.config.TelemetryProperties;
import java.time.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

@Component
public class IdempotencyStore {

    private static final Logger log = LoggerFactory.getLogger(IdempotencyStore.class);
    private static final String MARKER_VALUE = "1";

    private final StringRedisTemplate redisTemplate;
    private final String keyPrefix;
    private final Duration ttl;

    public IdempotencyStore(StringRedisTemplate redisTemplate, TelemetryProperties properties) {
        this.redisTemplate = redisTemplate;
        this.keyPrefix = properties.idempotency().keyPrefix();
        this.ttl = Duration.ofSeconds(properties.idempotency().ttlSeconds());
    }

    /**
     * Atomically claims an event_id using Redis SET NX EX.
     *
     * @return true if this is the first occurrence, false if it is a duplicate retry.
     */
    public boolean tryAcquire(String eventId) {
        String key = buildKey(eventId);
        try {
            Boolean acquired = redisTemplate.opsForValue().setIfAbsent(key, MARKER_VALUE, ttl);
            return Boolean.TRUE.equals(acquired);
        } catch (Exception ex) {
            throw new TelemetryBackendUnavailableException("Redis idempotency check failed", ex);
        }
    }

    /**
     * Releases an idempotency key on downstream Kafka publish failure so a retry can succeed.
     */
    public void releaseQuietly(String eventId) {
        String key = buildKey(eventId);
        try {
            redisTemplate.delete(key);
        } catch (Exception ex) {
            log.warn("Failed to release idempotency key={} after Kafka failure: {}", key, ex.getMessage());
        }
    }

    String buildKey(String eventId) {
        return keyPrefix + eventId;
    }
}
