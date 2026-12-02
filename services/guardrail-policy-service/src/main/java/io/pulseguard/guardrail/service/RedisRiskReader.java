package io.pulseguard.guardrail.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.pulseguard.guardrail.config.GuardrailProperties;
import io.pulseguard.guardrail.model.TenantRiskState;
import java.time.Clock;
import java.util.List;
import java.util.Optional;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

@Component
public class RedisRiskReader {

    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;
    private final String riskKeyPrefix;
    private final String heartbeatKey;
    private final boolean requireScorerHeartbeat;
    private final long riskStalenessMs;
    private final Clock clock;

    @Autowired
    public RedisRiskReader(
            StringRedisTemplate redisTemplate,
            ObjectMapper objectMapper,
            GuardrailProperties props
    ) {
        this(redisTemplate, objectMapper, props, Clock.systemUTC());
    }

    RedisRiskReader(
            StringRedisTemplate redisTemplate,
            ObjectMapper objectMapper,
            GuardrailProperties props,
            Clock clock
    ) {
        this.redisTemplate = redisTemplate;
        this.objectMapper = objectMapper;
        this.riskKeyPrefix = props.redis().riskKeyPrefix();
        this.heartbeatKey = props.redis().heartbeatKey();
        this.requireScorerHeartbeat = props.redis().requireScorerHeartbeat();
        this.riskStalenessMs = props.redis().riskStalenessMs();
        this.clock = clock;
    }

    /**
     * Fetches precomputed tenant risk state and scorer heartbeat in a single Redis MGET RTT.
     *
     * @throws ScorerUnavailableException if Redis fails, scorer heartbeat is absent/stale, or risk state is stale.
     */
    public Optional<TenantRiskState> readFreshRiskState(String tenantId) {
        String riskKey = riskKeyPrefix + tenantId;
        List<String> values;
        try {
            values = redisTemplate.opsForValue().multiGet(List.of(riskKey, heartbeatKey));
        } catch (Exception ex) {
            throw new ScorerUnavailableException("Redis read failed", ex);
        }

        if (values == null || values.size() < 2) {
            throw new ScorerUnavailableException("Unexpected empty Redis MGET response");
        }

        String rawRisk = values.get(0);
        String rawHeartbeat = values.get(1);
        long nowMs = clock.millis();

        if (requireScorerHeartbeat) {
            if (rawHeartbeat == null || rawHeartbeat.isBlank()) {
                throw new ScorerUnavailableException("Scorer heartbeat missing in Redis");
            }
            try {
                long hbMs = Long.parseLong(rawHeartbeat.trim());
                if (nowMs - hbMs > riskStalenessMs) {
                    throw new ScorerUnavailableException("Scorer heartbeat is stale");
                }
            } catch (NumberFormatException ex) {
                throw new ScorerUnavailableException("Malformed scorer heartbeat", ex);
            }
        }

        if (rawRisk == null || rawRisk.isBlank()) {
            return Optional.empty();
        }

        TenantRiskState state;
        try {
            state = objectMapper.readValue(rawRisk, TenantRiskState.class);
        } catch (Exception ex) {
            throw new ScorerUnavailableException("Failed to deserialize tenant risk state", ex);
        }

        if (nowMs - state.updatedAtMs() > riskStalenessMs) {
            if (requireScorerHeartbeat) {
                // Scorer heartbeat was verified fresh above; idle tenant window simply expired.
                return Optional.empty();
            }
            throw new ScorerUnavailableException("Tenant risk state is stale");
        }
        return Optional.of(state);
    }
}
