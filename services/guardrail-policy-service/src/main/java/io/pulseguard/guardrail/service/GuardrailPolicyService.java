package io.pulseguard.guardrail.service;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.pulseguard.guardrail.config.GuardrailProperties;
import io.pulseguard.guardrail.model.EvaluateRequest;
import io.pulseguard.guardrail.model.EvaluateResponse;
import io.pulseguard.guardrail.model.EvaluateResponse.Decision;
import io.pulseguard.guardrail.model.TenantRiskState;
import io.pulseguard.guardrail.service.LocalSlidingWindowGuard.LocalSnapshot;
import java.util.Optional;
import org.springframework.stereotype.Service;

@Service
public class GuardrailPolicyService {

    private static final String FALLBACK_MODEL_VERSION = "deterministic-fallback-v1";
    private static final String NO_ML_HISTORY_MODEL = "none-cold-start";

    private final RedisRiskReader riskReader;
    private final LocalSlidingWindowGuard localGuard;
    private final CircuitBreaker circuitBreaker;
    private final GuardrailProperties properties;
    private final MeterRegistry meterRegistry;
    private final Timer evaluateTimer;
    private final DistributionSummary riskScoreSummary;

    public GuardrailPolicyService(
            RedisRiskReader riskReader,
            LocalSlidingWindowGuard localGuard,
            CircuitBreaker riskStoreCircuitBreaker,
            GuardrailProperties properties,
            MeterRegistry meterRegistry
    ) {
        this.riskReader = riskReader;
        this.localGuard = localGuard;
        this.circuitBreaker = riskStoreCircuitBreaker;
        this.properties = properties;
        this.meterRegistry = meterRegistry;

        this.evaluateTimer = Timer.builder("guardrail.evaluate.latency")
                .description("Synchronous guardrail /v1/evaluate latency")
                .publishPercentileHistogram()
                .register(meterRegistry);

        this.riskScoreSummary = DistributionSummary.builder("guardrail.risk.score")
                .description("Distribution of evaluated guardrail risk scores")
                .publishPercentileHistogram()
                .register(meterRegistry);
    }

    public EvaluateResponse evaluate(EvaluateRequest request) {
        return evaluateTimer.record(() -> doEvaluate(request));
    }

    private EvaluateResponse doEvaluate(EvaluateRequest request) {
        LocalSnapshot local = localGuard.recordAndEvaluate(request);

        EvaluateResponse response;
        try {
            Optional<TenantRiskState> maybeRisk = circuitBreaker.executeSupplier(
                    () -> riskReader.readFreshRiskState(request.tenantId())
            );
            response = combineMlAndLocal(maybeRisk, local);
        } catch (Exception ex) {
            response = evaluateFallback(local);
        }

        riskScoreSummary.record(response.riskScore());
        meterRegistry.counter(
                "guardrail.decisions",
                "decision", response.decision().name(),
                "source", response.source()
        ).increment();
        return response;
    }

    private EvaluateResponse combineMlAndLocal(Optional<TenantRiskState> maybeRisk, LocalSnapshot local) {
        double throttleThr = properties.policy().throttleThreshold();
        double blockThr = properties.policy().blockThreshold();

        if (maybeRisk.isEmpty()) {
            Decision decision = toDecision(local.riskScore(), throttleThr, blockThr);
            String reason = decision == Decision.ALLOW ? "NORMAL" : local.reason();
            return new EvaluateResponse(
                    decision,
                    roundScore(local.riskScore()),
                    "ML_AND_RULES",
                    NO_ML_HISTORY_MODEL,
                    reason
            );
        }

        TenantRiskState ml = maybeRisk.get();
        double combinedScore = Math.min(1.0, Math.max(ml.riskScore(), local.riskScore()));
        Decision decision = toDecision(combinedScore, throttleThr, blockThr);

        String reason;
        if (decision == Decision.ALLOW) {
            reason = "NORMAL";
        } else if (ml.riskScore() >= local.riskScore() && ml.reasonTags() != null && !ml.reasonTags().isEmpty()) {
            reason = "ML_RISK:" + String.join(",", ml.reasonTags());
        } else {
            reason = local.reason();
        }

        return new EvaluateResponse(
                decision,
                roundScore(combinedScore),
                "ML_AND_RULES",
                ml.modelVersion(),
                reason
        );
    }

    private EvaluateResponse evaluateFallback(LocalSnapshot local) {
        meterRegistry.counter("guardrail.fallback.invocations").increment();

        double throttleThr = properties.policy().throttleThreshold();
        double blockThr = properties.policy().blockThreshold();
        Decision decision = toDecision(local.riskScore(), throttleThr, blockThr);
        String reason = decision == Decision.ALLOW
                ? "CIRCUIT_BREAKER_LOCAL_ALLOW"
                : "CIRCUIT_BREAKER:" + local.reason();

        return new EvaluateResponse(
                decision,
                roundScore(local.riskScore()),
                "FALLBACK_LOCAL_RULES",
                FALLBACK_MODEL_VERSION,
                reason
        );
    }

    private static Decision toDecision(double score, double throttleThr, double blockThr) {
        if (score >= blockThr) {
            return Decision.BLOCK;
        }
        if (score >= throttleThr) {
            return Decision.THROTTLE;
        }
        return Decision.ALLOW;
    }

    private static double roundScore(double val) {
        return Math.round(Math.max(0.0, Math.min(1.0, val)) * 1_000_000.0) / 1_000_000.0;
    }
}
