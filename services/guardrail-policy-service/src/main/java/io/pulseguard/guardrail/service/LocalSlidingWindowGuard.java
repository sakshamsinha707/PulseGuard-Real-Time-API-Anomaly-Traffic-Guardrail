package io.pulseguard.guardrail.service;

import io.pulseguard.guardrail.config.GuardrailProperties;
import io.pulseguard.guardrail.model.EvaluateRequest;
import java.time.Clock;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class LocalSlidingWindowGuard {

    private static final int MIN_SAMPLES_FOR_ERROR_RULE = 5;

    private final int windowSeconds;
    private final double throttleRps;
    private final double blockRps;
    private final double throttleErrorRate;
    private final double blockErrorRate;
    private final Clock clock;
    private final ConcurrentHashMap<String, TenantRing> tenantWindows = new ConcurrentHashMap<>();

    @Autowired
    public LocalSlidingWindowGuard(GuardrailProperties props) {
        this(props, Clock.systemUTC());
    }

    LocalSlidingWindowGuard(GuardrailProperties props, Clock clock) {
        GuardrailProperties.PolicyConfig policy = props.policy();
        this.windowSeconds = policy.localWindowSeconds();
        this.throttleRps = policy.localThrottleRps();
        this.blockRps = policy.localBlockRps();
        this.throttleErrorRate = policy.localThrottleErrorRate();
        this.blockErrorRate = policy.localBlockErrorRate();
        this.clock = clock;
    }

    public LocalSnapshot recordAndEvaluate(EvaluateRequest request) {
        long nowMs = request.timestampMs() != null ? request.timestampMs() : clock.millis();
        long nowSec = nowMs / 1000L;
        boolean isError = request.statusCode() != null && request.statusCode() >= 400;

        TenantRing ring = tenantWindows.computeIfAbsent(request.tenantId(), k -> new TenantRing(windowSeconds));
        WindowCounts counts = ring.recordAndSum(nowSec, isError);

        double rps = counts.total() / (double) windowSeconds;
        double errorRate = counts.total() > 0 ? counts.errors() / (double) counts.total() : 0.0;

        double rpsScore = scoreVelocity(rps);
        double errScore = counts.total() >= MIN_SAMPLES_FOR_ERROR_RULE ? scoreErrorRate(errorRate) : 0.0;
        double localRisk = Math.min(1.0, Math.max(rpsScore, errScore));

        String reason = "NORMAL";
        if (rps >= blockRps || rps >= throttleRps) {
            reason = "LOCAL_VELOCITY_RULE";
        } else if (counts.total() >= MIN_SAMPLES_FOR_ERROR_RULE && errorRate >= throttleErrorRate) {
            reason = "LOCAL_ERROR_RATE_RULE";
        }

        return new LocalSnapshot(counts.total(), rps, errorRate, localRisk, reason);
    }

    private double scoreVelocity(double rps) {
        if (rps >= blockRps) {
            return 0.90;
        }
        if (rps >= throttleRps) {
            return 0.60 + 0.20 * ((rps - throttleRps) / Math.max(1.0, blockRps - throttleRps));
        }
        return 0.40 * (rps / Math.max(1.0, throttleRps));
    }

    private double scoreErrorRate(double errorRate) {
        if (errorRate >= blockErrorRate) {
            return 0.88;
        }
        if (errorRate >= throttleErrorRate) {
            return 0.60 + 0.20 * ((errorRate - throttleErrorRate) / Math.max(0.05, blockErrorRate - throttleErrorRate));
        }
        return 0.30 * (errorRate / Math.max(0.05, throttleErrorRate));
    }

    public record LocalSnapshot(
            long windowCount,
            double rps,
            double errorRate,
            double riskScore,
            String reason
    ) {
    }

    private record WindowCounts(long total, long errors) {
    }

    private static final class TenantRing {
        private final int size;
        private final long[] bucketSec;
        private final long[] totalCounts;
        private final long[] errorCounts;

        TenantRing(int size) {
            this.size = size;
            this.bucketSec = new long[size];
            this.totalCounts = new long[size];
            this.errorCounts = new long[size];
        }

        synchronized WindowCounts recordAndSum(long nowSec, boolean isError) {
            int idx = (int) Math.floorMod(nowSec, size);
            if (bucketSec[idx] != nowSec) {
                bucketSec[idx] = nowSec;
                totalCounts[idx] = 0;
                errorCounts[idx] = 0;
            }
            totalCounts[idx]++;
            if (isError) {
                errorCounts[idx]++;
            }

            long cutoff = nowSec - size;
            long total = 0;
            long errors = 0;
            for (int i = 0; i < size; i++) {
                if (bucketSec[i] > cutoff) {
                    total += totalCounts[i];
                    errors += errorCounts[i];
                }
            }
            return new WindowCounts(total, errors);
        }
    }
}
